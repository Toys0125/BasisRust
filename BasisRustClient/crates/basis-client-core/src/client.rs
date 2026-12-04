use crate::observer_session::ObserverSession;
use crate::packet_diagnostics::{DropReason, PacketDiagnostics};
pub(crate) const OBSERVER_CANDIDATE_COUNT: usize = 3;

/// Whether non-observer load-sink sockets get the bulk-unreliable receive filter.
///
/// The filter drops top-level `Unreliable` and `CompactMerged` datagrams in the kernel, which
/// makes voice reception depend on how the server frames it. The Rust server frames voice as
/// `Merged` and slips through; LiteNetLib frames it as `CompactMerged` and does not. Disable
/// this when measuring all-client voice fanout against a non-Rust server so every leg measures
/// the same population.
fn legacy_fallback_enabled() -> bool {
    // Version rejections are unauthenticated LiteNetLib control traffic. Hosts
    // requiring the stronger v56 login can pin it by disabling legacy fallback.
    match std::env::var("BASIS_CLIENT_DISABLE_V55_FALLBACK") {
        Ok(value) => value != "1" && !value.eq_ignore_ascii_case("true"),
        Err(_) => true,
    }
}

fn load_sink_filter_enabled() -> bool {
    match std::env::var("BASIS_CLIENT_LOAD_SINK_FILTER") {
        Ok(value) => value != "0" && !value.eq_ignore_ascii_case("false"),
        Err(_) => true,
    }
}
use crate::avatar::{
    parse_server_avatar_metadata, shared_receive_handoff_ready, PoseState, ServerAvatarMetadata,
};
use crate::config::Config;
use crate::diagnostics::ClientAvatarDiagnostics;
use crate::identity::Identity;
use crate::net::mtu_probe_reply;
use crate::net::{
    any_local_addr, bind_udp_socket, configure_load_sink_socket, resolve_addr, socket_address_bytes,
};
use crate::transport::{
    parse_packet, FragmentResult, ReliableFragmentReassembler, ReliableReceiveState, ReliableSend,
    ACK_FLUSH_INTERVAL, PING_INTERVAL_TICKS, RESEND_INTERVAL_TICKS,
};
use crate::wire::{
    build_connection_payload, build_connection_payload_for_version, is_v55_version_rejection,
};
use anyhow::{anyhow, Result};
use basis_protocol::channels;
use basis_protocol::io::NetReader;
use basis_protocol::io::NetWriter;
use basis_protocol::login::{connection_payload_hash, did_login_transcript};
use basis_protocol::messages::{BasisDeserialize, BytesMessage, ReadyMessage, ServerNetIdMessage};
use basis_protocol::version::{LEGACY_SERVER_VERSION, LITENETLIB_PROTOCOL_ID, SERVER_VERSION};
use basis_transport::{
    dotnet_utc_ticks, relative_sequence, DeliveryMethod, PacketProperty, DEFAULT_WINDOW_SIZE,
    LITENETLIB_CHANNELED_HEADER_SIZE, LITENETLIB_FRAGMENTED_HEADER_SIZE, LITENETLIB_INITIAL_MTU,
    MAX_SEQUENCE, RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};
use chacha20poly1305::{
    aead::{AeadInPlace, KeyInit},
    ChaCha20Poly1305, Nonce,
};
use hkdf::Hkdf;
use sha2::Sha256;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU8, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, Notify};
use tokio::time;
use tracing::{debug, error, info, trace, warn};
use x25519_dalek::{PublicKey, StaticSecret};

fn read_server_net_id_assignments(payload: &[u8]) -> Option<Vec<ServerNetIdMessage>> {
    let mut reader = NetReader::new(payload);
    let count = reader.get_u16().ok()?;
    let mut messages = Vec::with_capacity(count as usize);
    for _ in 0..count {
        messages.push(ServerNetIdMessage::deserialize(&mut reader).ok()?);
    }
    Some(messages)
}

pub(crate) struct BasisClient {
    pub(crate) index: usize,
    pub(crate) socket: Arc<UdpSocket>,
    pub(crate) server_addr: SocketAddr,
    pub(crate) connect_time: i64,
    pub(crate) connection_number: u8,
    pub(crate) local_peer_id: i32,
    pub(crate) remote_peer_id: Mutex<Option<i32>>,
    pub(crate) connected: AtomicBool,
    pub(crate) in_use: AtomicBool,
    pub(crate) intentional_reconnect: AtomicBool,
    pub(crate) movement_sequence: AtomicU8,
    pub(crate) voice_sequence: AtomicU8,
    pub(crate) reliable_sequences: [AtomicU16; 256],
    pub(crate) fragment_id: AtomicU16,
    pub(crate) ping_sequence: AtomicU16,
    pub(crate) pending_reliable: Mutex<VecDeque<ReliableSend>>,
    pub(crate) pending_reliable_active: AtomicBool,
    /// Some channel's ACK window has changed and an ACK is owed. Lets the flush tick skip the
    /// receive-state mutex entirely when there is nothing to send, which is the common case.
    pub(crate) ack_pending: AtomicBool,
    pub(crate) shared_receive: AtomicBool,
    pub(crate) shared_receive_eligible: AtomicBool,
    pub(crate) receive_shutdown: Notify,
    pub(crate) received_reliable: StdMutex<ReliableReceiveState>,
    pub(crate) fragment_reassembler: StdMutex<ReliableFragmentReassembler>,
    pub(crate) server_avatar_metadata: StdMutex<Option<ServerAvatarMetadata>>,
    pub(crate) force_avatar_keyframe: AtomicBool,
    pub(crate) pose: Mutex<PoseState>,
    pub(crate) avatar_observer: Option<Arc<ObserverSession>>,
    pub(crate) scene_session: Option<Arc<crate::scene::SceneSession>>,
    pub(crate) persistence_session: Option<Arc<crate::persistence::PersistenceSession>>,
    pub(crate) image_benchmark: Option<Arc<crate::image_benchmark::ImageBenchmarkSession>>,
    pub(crate) media_benchmark: Option<Arc<crate::media_benchmark::MediaBenchmarkSession>>,
    pub(crate) image_network_id: AtomicU16,
    pub(crate) packet_diagnostics: PacketDiagnostics,
    pub(crate) avatar_diagnostics: Option<Arc<ClientAvatarDiagnostics>>,
    pub(crate) voice_diagnostics: Option<crate::voice_diagnostics::VoiceDiagnostics>,
    pub(crate) identity: Identity,
    pub(crate) connection_secret: [u8; 32],
    pub(crate) connection_public: [u8; 32],
    pub(crate) connection_payload_hash: StdMutex<[u8; 32]>,
    pub(crate) sealed_outbound: StdMutex<Option<([u8; 32], u64)>>,
    /// Version for this exact connection; v55 is permitted only after a matching
    /// structured rejection from the target server.
    pub(crate) protocol_version: AtomicU16,
    pub(crate) legacy_retry_payload: StdMutex<Option<Vec<u8>>>,
}

// Keep connection keys and the password-bearing legacy payload out of diagnostics.
impl std::fmt::Debug for BasisClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BasisClient")
            .field("index", &self.index)
            .field("socket", &self.socket)
            .field("server_addr", &self.server_addr)
            .field("connect_time", &self.connect_time)
            .field("connection_number", &self.connection_number)
            .field("local_peer_id", &self.local_peer_id)
            .field("remote_peer_id", &self.remote_peer_id)
            .field("connected", &self.connected)
            .field("in_use", &self.in_use)
            .field("intentional_reconnect", &self.intentional_reconnect)
            .field("movement_sequence", &self.movement_sequence)
            .field("voice_sequence", &self.voice_sequence)
            .field("reliable_sequences", &self.reliable_sequences)
            .field("fragment_id", &self.fragment_id)
            .field("ping_sequence", &self.ping_sequence)
            .field("pending_reliable", &self.pending_reliable)
            .field("pending_reliable_active", &self.pending_reliable_active)
            .field("ack_pending", &self.ack_pending)
            .field("shared_receive", &self.shared_receive)
            .field("shared_receive_eligible", &self.shared_receive_eligible)
            .field("receive_shutdown", &self.receive_shutdown)
            .field("received_reliable", &self.received_reliable)
            .field("fragment_reassembler", &self.fragment_reassembler)
            .field("server_avatar_metadata", &self.server_avatar_metadata)
            .field("force_avatar_keyframe", &self.force_avatar_keyframe)
            .field("pose", &self.pose)
            .field("avatar_observer", &self.avatar_observer)
            .field("scene_session", &self.scene_session)
            .field("image_benchmark", &self.image_benchmark)
            .field("image_network_id", &self.image_network_id)
            .field("packet_diagnostics", &self.packet_diagnostics)
            .field("avatar_diagnostics", &self.avatar_diagnostics)
            .field("voice_diagnostics", &self.voice_diagnostics)
            .field("identity", &self.identity)
            .field("connection_secret", &"<redacted>")
            .field("connection_public", &self.connection_public)
            .field("connection_payload_hash", &self.connection_payload_hash)
            .field("sealed_outbound", &"<redacted>")
            .field("protocol_version", &self.protocol_version)
            .field("legacy_retry_payload", &"<redacted>")
            .finish()
    }
}

impl BasisClient {
    fn observe_image_network_id(&self, message: ServerNetIdMessage) {
        if let Some(session) = &self.media_benchmark {
            session.note_net_id(
                self.index,
                &message.net_id_message.player_id,
                message.ushort_unique_id_message.unique_id_ushort,
            );
        }
        if message.net_id_message.player_id != crate::image_benchmark::IMAGE_MANAGER_IDENTIFIER {
            return;
        }
        let previous = self.image_network_id.swap(
            message.ushort_unique_id_message.unique_id_ushort,
            Ordering::AcqRel,
        );
        if previous == u16::MAX {
            if let Some(session) = &self.image_benchmark {
                session.note_net_id(self.index);
            }
        }
    }

    pub(crate) async fn start(
        index: usize,
        config: &Config,
        mut ready: ReadyMessage,
        spawn_base: [f32; 3],
        shared_maintenance_enabled: bool,
    ) -> Result<Arc<Self>> {
        let server_addr = resolve_addr(&config.ip, config.port)?;
        let socket = bind_udp_socket(any_local_addr(server_addr))?;
        socket.connect(server_addr).await?;
        let socket = Arc::new(socket);
        let connect_time = dotnet_utc_ticks();
        let local_peer_id = index as i32;
        let identity = Identity::random();
        ready.player_meta_data_message.player_uuid = identity.did_key();
        let secret = StaticSecret::random_from_rng(rand::rngs::OsRng);
        let connection_public = PublicKey::from(&secret).to_bytes();
        let connection_secret = secret.to_bytes();
        let client = Arc::new(Self {
            index,
            socket,
            server_addr,
            connect_time,
            connection_number: 0,
            local_peer_id,
            remote_peer_id: Mutex::new(None),
            connected: AtomicBool::new(false),
            in_use: AtomicBool::new(false),
            intentional_reconnect: AtomicBool::new(false),
            movement_sequence: AtomicU8::new(0),
            voice_sequence: AtomicU8::new(0),
            reliable_sequences: std::array::from_fn(|_| AtomicU16::new(0)),
            fragment_id: AtomicU16::new(0),
            ping_sequence: AtomicU16::new(0),
            pending_reliable: Mutex::new(VecDeque::new()),
            pending_reliable_active: AtomicBool::new(false),
            ack_pending: AtomicBool::new(false),
            shared_receive: AtomicBool::new(false),
            shared_receive_eligible: AtomicBool::new(false),
            receive_shutdown: Notify::new(),
            received_reliable: StdMutex::new(ReliableReceiveState::default()),
            fragment_reassembler: StdMutex::new(ReliableFragmentReassembler::default()),
            server_avatar_metadata: StdMutex::new(None),
            force_avatar_keyframe: AtomicBool::new(false),
            pose: Mutex::new(PoseState::new_at(spawn_base)),
            avatar_observer: (index < OBSERVER_CANDIDATE_COUNT)
                .then(|| config.observer_session.clone())
                .flatten(),
            scene_session: (index == 0).then(|| config.scene_session.clone()).flatten(),
            persistence_session: config.persistence_session.clone(),
            image_benchmark: config.image_benchmark.clone(),
            media_benchmark: config.media_benchmark.clone(),
            image_network_id: AtomicU16::new(u16::MAX),
            packet_diagnostics: PacketDiagnostics::default(),
            avatar_diagnostics: ClientAvatarDiagnostics::enabled_from_env()
                .then(|| Arc::new(ClientAvatarDiagnostics::default())),
            voice_diagnostics: crate::voice_diagnostics::VoiceDiagnostics::enabled()
                .then(|| crate::voice_diagnostics::VoiceDiagnostics::new(index)),
            identity,
            connection_secret,
            connection_public,
            connection_payload_hash: StdMutex::new([0; 32]),
            sealed_outbound: StdMutex::new(None),
            protocol_version: AtomicU16::new(SERVER_VERSION),
            legacy_retry_payload: StdMutex::new(None),
        });

        client
            .start_client(config, &ready, shared_maintenance_enabled)
            .await?;
        Ok(client)
    }

    pub(crate) async fn start_client(
        self: &Arc<Self>,
        config: &Config,
        ready: &ReadyMessage,
        shared_maintenance_enabled: bool,
    ) -> Result<()> {
        let payload = build_connection_payload(config, ready, &self.connection_public)?;
        let legacy_payload = if legacy_fallback_enabled() {
            Some(build_connection_payload_for_version(
                config,
                ready,
                &self.connection_public,
                LEGACY_SERVER_VERSION,
            )?)
        } else {
            None
        };
        let mut reader = NetReader::new(&payload);
        let _version = reader.get_u16()?;
        basis_protocol::application::NetworkApplication::try_read(&mut reader)
            .ok_or_else(|| anyhow!("invalid connection application"))?;
        BytesMessage::deserialize(&mut reader)?;
        let payload_hash = connection_payload_hash(reader.remaining_slice());
        if self.in_use.swap(true, Ordering::SeqCst) {
            error!("Call Shutdown First!");
            return Err(anyhow!("Call Shutdown First!"));
        }
        *self.connection_payload_hash.lock().unwrap() = payload_hash;
        *self.sealed_outbound.lock().unwrap() = None;
        self.protocol_version
            .store(SERVER_VERSION, Ordering::Release);
        *self.legacy_retry_payload.lock().unwrap() = legacy_payload;
        let request = self.make_connect_request(&payload);
        self.send_connected(&request).await?;
        debug!(
            "client {} sent connect request to {}",
            self.index, self.server_addr
        );

        // Every freshly-created client starts with a dedicated receive task so reconnect/auth
        // always has a path for the DID challenge. On Linux, the shared receiver takes over only
        // after the client has observed post-auth server traffic and marks itself eligible.
        let client = self.clone();
        tokio::spawn(async move {
            let index = client.index;
            if let Err(err) = client.clone().receive_loop().await {
                debug!("client {index} receive loop ended: {err}");
                client.deactivate();
            }
        });

        if !shared_maintenance_enabled {
            let client = self.clone();
            tokio::spawn(async move {
                client.maintenance_loop().await;
            });
        }

        Ok(())
    }

    pub(crate) fn seal_connected(&self, bytes: &[u8]) -> Result<Option<Vec<u8>>> {
        anyhow::ensure!(!bytes.is_empty(), "cannot seal an empty datagram");
        let datagram = {
            let mut guard = self.sealed_outbound.lock().unwrap();
            if let Some((key, counter)) = guard.as_mut() {
                *counter = counter
                    .checked_add(1)
                    .filter(|next| *next <= i64::MAX as u64)
                    .ok_or_else(|| anyhow!("client datagram encryption counter exhausted"))?;
                let mut nonce = [0u8; 12];
                nonce[..8].copy_from_slice(&counter.to_le_bytes());
                let mut packet = bytes.to_vec();
                let cipher = ChaCha20Poly1305::new((&*key).into());
                let tag = cipher
                    .encrypt_in_place_detached(
                        Nonce::from_slice(&nonce),
                        &bytes[..1],
                        &mut packet[1..],
                    )
                    .map_err(|_| anyhow!("cannot encrypt client datagram"))?;
                packet.extend_from_slice(&tag);
                packet.extend_from_slice(&counter.to_le_bytes());
                Some(packet)
            } else {
                None
            }
        };
        Ok(datagram)
    }

    pub(crate) async fn send_connected(&self, bytes: &[u8]) -> Result<()> {
        let datagram = self.seal_connected(bytes)?;
        self.socket
            .send(datagram.as_deref().unwrap_or(bytes))
            .await?;
        Ok(())
    }

    pub(crate) fn make_connect_request(&self, payload: &[u8]) -> Vec<u8> {
        let addr_bytes = socket_address_bytes(self.server_addr);
        let mut writer = NetWriter::with_capacity(18 + addr_bytes.len() + payload.len());
        writer.put_u8(PacketProperty::ConnectRequest as u8 | (self.connection_number << 5));
        writer.put_i32(LITENETLIB_PROTOCOL_ID);
        writer.put_i64(self.connect_time);
        writer.put_i32(self.local_peer_id);
        writer.put_u8(addr_bytes.len() as u8);
        writer.put_bytes(&addr_bytes);
        writer.put_bytes(payload);
        writer.into_vec()
    }

    pub(crate) fn stop_receive_loop(&self) {
        // A UDP recv future otherwise keeps this Arc (and its socket FD) alive indefinitely when
        // a connection attempt is replaced without receiving a final server packet.
        self.receive_shutdown.notify_one();
    }

    pub(crate) fn deactivate(&self) {
        self.in_use.store(false, Ordering::SeqCst);
        if self.connected.swap(false, Ordering::SeqCst) {
            if let Some(session) = &self.image_benchmark {
                session.note_disconnect(self.index);
            }
        }
        if let Some(session) = &self.persistence_session {
            session.cancel(self.index, self.connect_time);
        }
        if let Some(session) = &self.avatar_observer {
            session.release((self.index, self.connect_time));
        }
        let drops = self.packet_diagnostics.snapshot();
        if drops.iter().any(|count| *count != 0) {
            debug!(client = self.index, ?drops, "packet drop counts: empty, unknown_property, short_header, invalid_ack_size, invalid_merged, shared_handoff_full");
        }
        self.stop_receive_loop();
    }

    pub(crate) async fn disconnect(&self) {
        self.deactivate();
        info!("client {} called disconnect", self.index);
        let mut packet = NetWriter::with_capacity(9);
        packet.put_u8(PacketProperty::Disconnect as u8 | (self.connection_number << 5));
        packet.put_i64(self.connect_time);
        let _ = self.send_connected(&packet.into_vec()).await;
        info!("client {} worker thread stopped", self.index);
    }

    pub(crate) async fn send_unreliable(&self, channel: u8, payload: &[u8]) -> Result<()> {
        if !self.connected.load(Ordering::Relaxed) {
            return Ok(());
        }
        let mut packet = Vec::with_capacity(2 + payload.len());
        packet.push(PacketProperty::Unreliable as u8 | (self.connection_number << 5));
        packet.push(channel);
        packet.extend_from_slice(payload);
        trace!(
            "client {} sending unreliable channel={} bytes={} header={:02x} {:02x}",
            self.index,
            channel,
            payload.len(),
            packet[0],
            packet[1]
        );
        self.send_connected(&packet).await?;
        Ok(())
    }

    pub(crate) async fn current_position(&self) -> [f32; 3] {
        self.pose.lock().await.position()
    }

    pub(crate) async fn remote_peer_id(&self) -> Option<u16> {
        let id = *self.remote_peer_id.lock().await;
        id.and_then(|id| {
            if (0..=u16::MAX as i32).contains(&id) {
                Some(id as u16)
            } else {
                None
            }
        })
    }

    pub(crate) async fn mark_reliable_sent(&self, sent: &ReliableSend, sent_at: SystemTime) {
        let mut pending = self.pending_reliable.lock().await;
        if let Some(item) = pending.iter_mut().find(|item| {
            item.channel_id == sent.channel_id
                && item.sequence == sent.sequence
                && item.bytes == sent.bytes
        }) {
            item.last_sent = Some(sent_at);
        }
    }

    /// Promote unsent queue records into each channel's 128-sequence window. Sequence numbers
    /// are assigned only here, so a large queued payload cannot wrap and alias before it is
    /// admitted to the protocol window. This function is synchronous and is called under the
    /// pending queue mutex; callers perform socket writes only after it returns.
    pub(crate) fn promote_reliable_window(
        &self,
        pending: &mut VecDeque<ReliableSend>,
    ) -> Vec<ReliableSend> {
        let mut queued = [false; 256];
        let mut oldest = [None; 256];
        for item in pending.iter() {
            let index = item.channel_id as usize;
            if let Some(sequence) = item.sequence {
                oldest[index].get_or_insert(sequence);
            } else {
                queued[index] = true;
            }
        }

        let mut next = [0u16; 256];
        let mut capacity = [0usize; 256];
        for channel in 0..256 {
            if !queued[channel] {
                continue;
            }
            let sequence = self.reliable_sequences[channel].load(Ordering::Relaxed) % MAX_SEQUENCE;
            next[channel] = sequence;
            let start = oldest[channel].unwrap_or(sequence);
            let span = relative_sequence(sequence, start);
            if (0..=DEFAULT_WINDOW_SIZE as i32).contains(&span) {
                capacity[channel] = DEFAULT_WINDOW_SIZE - span as usize;
            }
        }

        let now = SystemTime::now();
        let mut promoted = Vec::new();
        let mut changed = [false; 256];
        for item in pending.iter_mut() {
            if item.sequence.is_some() {
                continue;
            }
            let index = item.channel_id as usize;
            if capacity[index] == 0 {
                continue;
            }
            let sequence = next[index];
            next[index] = sequence.wrapping_add(1) % MAX_SEQUENCE;
            capacity[index] -= 1;
            changed[index] = true;
            item.sequence = Some(sequence);
            item.bytes[1..3].copy_from_slice(&sequence.to_le_bytes());
            // Reserve the record before releasing the lock, preventing another maintenance
            // pass from selecting it while this batch awaits socket writes.
            item.last_sent = Some(now);
            promoted.push(item.clone());
        }
        for channel in 0..256 {
            if changed[channel] {
                self.reliable_sequences[channel].store(next[channel], Ordering::Relaxed);
            }
        }
        promoted
    }

    pub(crate) async fn pump_reliable_window(&self) -> Result<()> {
        if !self.connected.load(Ordering::Relaxed) {
            return Ok(());
        }
        let promoted = {
            let mut pending = self.pending_reliable.lock().await;
            let promoted = self.promote_reliable_window(&mut pending);
            self.pending_reliable_active
                .store(!pending.is_empty(), Ordering::Relaxed);
            promoted
        };
        for (index, packet) in promoted.iter().enumerate() {
            if let Err(err) = self.send_connected(&packet.bytes).await {
                let mut pending = self.pending_reliable.lock().await;
                for unsent in &promoted[index..] {
                    if let Some(current) = pending.iter_mut().find(|current| {
                        current.channel_id == unsent.channel_id
                            && current.sequence == unsent.sequence
                            && current.bytes == unsent.bytes
                    }) {
                        current.last_sent = None;
                    }
                }
                return Err(err);
            }
            self.mark_reliable_sent(packet, SystemTime::now()).await;
        }
        Ok(())
    }

    pub(crate) async fn send_reliable_ordered(&self, channel: u8, payload: &[u8]) -> Result<()> {
        self.send_reliable_message(channel, payload, DeliveryMethod::ReliableOrdered)
            .await
    }

    pub(crate) async fn send_reliable_message(
        &self,
        channel: u8,
        payload: &[u8],
        delivery: DeliveryMethod,
    ) -> Result<()> {
        anyhow::ensure!(
            matches!(
                delivery,
                DeliveryMethod::ReliableOrdered | DeliveryMethod::ReliableUnordered
            ),
            "unsupported reliable delivery method"
        );
        if !self.connected.load(Ordering::Relaxed) {
            return Ok(());
        }

        let channel_id = DeliveryMethod::channel_id(channel, delivery);
        let mut packets = Vec::new();
        if payload.len() + LITENETLIB_CHANNELED_HEADER_SIZE <= LITENETLIB_INITIAL_MTU {
            let mut packet = Vec::with_capacity(LITENETLIB_CHANNELED_HEADER_SIZE + payload.len());
            packet.push(PacketProperty::Channeled as u8 | (self.connection_number << 5));
            packet.extend_from_slice(&0u16.to_le_bytes());
            packet.push(channel_id);
            packet.extend_from_slice(payload);
            packets.push(ReliableSend {
                channel_id,
                sequence: None,
                bytes: packet,
                last_sent: None,
            });
        } else {
            let total_fragments = payload.len().div_ceil(RELIABLE_FRAGMENT_PAYLOAD_SIZE);
            if total_fragments > u16::MAX as usize {
                return Err(anyhow!(
                    "reliable payload requires {} fragments, exceeding LiteNetLib limit",
                    total_fragments
                ));
            }

            let fragment_id = self
                .fragment_id
                .fetch_add(1, Ordering::SeqCst)
                .wrapping_add(1);
            packets.reserve(total_fragments);
            for (part, chunk) in payload.chunks(RELIABLE_FRAGMENT_PAYLOAD_SIZE).enumerate() {
                let mut packet =
                    Vec::with_capacity(LITENETLIB_FRAGMENTED_HEADER_SIZE + chunk.len());
                packet.push(PacketProperty::Channeled as u8 | (self.connection_number << 5) | 0x80);
                packet.extend_from_slice(&0u16.to_le_bytes());
                packet.push(channel_id);
                packet.extend_from_slice(&fragment_id.to_le_bytes());
                packet.extend_from_slice(&(part as u16).to_le_bytes());
                packet.extend_from_slice(&(total_fragments as u16).to_le_bytes());
                packet.extend_from_slice(chunk);
                packets.push(ReliableSend {
                    channel_id,
                    sequence: None,
                    bytes: packet,
                    last_sent: None,
                });
            }
        }

        // Record the complete message before its first datagram can elicit an ACK. If a send
        // fails, every packet remains queued (unsent entries have last_sent == None) for retry.
        {
            let mut pending = self.pending_reliable.lock().await;
            pending.extend(packets.iter().cloned());
            self.pending_reliable_active.store(true, Ordering::Relaxed);
        }
        self.pump_reliable_window().await
    }

    pub(crate) async fn receive_loop(self: Arc<Self>) -> Result<()> {
        let mut buffer = vec![0u8; 65535];
        loop {
            if !self.in_use.load(Ordering::Relaxed) || self.shared_receive.load(Ordering::Relaxed) {
                break;
            }
            let len = tokio::select! {
                result = self.socket.recv(&mut buffer) => result?,
                _ = self.receive_shutdown.notified() => break,
            };
            self.handle_packet(&buffer[..len]).await?;
        }
        Ok(())
    }

    pub(crate) fn record_unparsed_packet(&self, bytes: &[u8]) {
        let reason = match bytes.first().copied() {
            None => DropReason::Empty,
            Some(first) if PacketProperty::from_byte(first).is_none() => {
                DropReason::UnknownProperty
            }
            _ => DropReason::ShortHeader,
        };
        self.packet_diagnostics.record(self.index, reason);
    }

    pub(crate) async fn handle_packet(&self, bytes: &[u8]) -> Result<()> {
        let mut voice_received_at = None;
        self.handle_packet_with_timestamp(bytes, &mut voice_received_at)
            .await
    }

    // Lazily timestamp the first voice frame, then reuse it for the remaining
    // frames in this transport datagram. Non-voice traffic needs no extra clock read.
    pub(crate) async fn handle_packet_with_timestamp(
        &self,
        bytes: &[u8],
        voice_received_at: &mut Option<std::time::Instant>,
    ) -> Result<()> {
        let packet = match parse_packet(bytes) {
            Some(packet) => packet,
            None => {
                self.record_unparsed_packet(bytes);
                return Ok(());
            }
        };
        trace!("client {} received {:?}", self.index, packet.property);
        self.note_received_packet();
        match packet.property {
            PacketProperty::ConnectAccept
                if bytes.len() == 15
                    && i64::from_le_bytes(bytes[1..9].try_into().unwrap()) == self.connect_time =>
            {
                let remote_peer = i32::from_le_bytes(bytes[11..15].try_into().unwrap());
                // Connection established: v56 no longer needs the prebuilt v55 retry.
                self.legacy_retry_payload.lock().unwrap().take();
                *self.remote_peer_id.lock().await = Some(remote_peer);
                if self.index != 0 && self.avatar_observer.is_none() && load_sink_filter_enabled() {
                    if let Err(err) = configure_load_sink_socket(&self.socket) {
                        warn!(
                            "client {} failed to enable load-sink receive filter: {err}",
                            self.index
                        );
                    }
                }
                if !self.connected.swap(true, Ordering::SeqCst) {
                    if let Some(session) = &self.image_benchmark {
                        session.note_connected(self.index);
                    }
                }
                self.refresh_shared_receive_eligibility();
                info!(
                    "client {} connected as remote peer {} with Basis protocol v{}",
                    self.index,
                    remote_peer,
                    self.protocol_version.load(Ordering::Acquire)
                );
            }
            PacketProperty::ConnectAccept => {}
            PacketProperty::Disconnect
            | PacketProperty::PeerNotFound
            | PacketProperty::InvalidProtocol => {
                // Late repeats of the *old* v56 rejection must not tear down
                // a v55 retry that is in progress or already accepted.
                if packet.property == PacketProperty::Disconnect
                    && packet.connection_number == self.connection_number
                    && self.protocol_version.load(Ordering::Acquire) == LEGACY_SERVER_VERSION
                    && bytes.get(1..9) == Some(self.connect_time.to_le_bytes().as_slice())
                    && is_v55_version_rejection(packet.payload)
                {
                    return Ok(());
                }
                if packet.property == PacketProperty::Disconnect
                    && packet.connection_number == self.connection_number
                    && !self.connected.load(Ordering::Acquire)
                    && self.in_use.load(Ordering::Acquire)
                    && bytes.get(1..9) == Some(self.connect_time.to_le_bytes().as_slice())
                    && is_v55_version_rejection(packet.payload)
                    && self.legacy_retry_payload.lock().unwrap().is_some()
                    && self
                        .protocol_version
                        .compare_exchange(
                            SERVER_VERSION,
                            LEGACY_SERVER_VERSION,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                {
                    let retry = self.legacy_retry_payload.lock().unwrap().take();
                    if let Some(retry) = retry {
                        warn!("client {}: server reports protocol v55; retrying legacy unencrypted login", self.index);
                        self.send_connected(&self.make_connect_request(&retry))
                            .await?;
                        return Ok(());
                    }
                }
                let reason =
                    if packet.property == PacketProperty::Disconnect && packet.payload.len() >= 2 {
                        let length =
                            u16::from_le_bytes([packet.payload[0], packet.payload[1]]) as usize;
                        if packet.payload.len() >= 2 + length {
                            std::str::from_utf8(&packet.payload[2..2 + length]).ok()
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                warn!(
                    "client {} disconnected/rejected by server: {:?} reason={:?}",
                    self.index, packet.property, reason
                );
                self.deactivate();
            }
            PacketProperty::Ping => {
                if let Some(sequence) = packet.sequence {
                    self.send_pong(sequence).await?;
                }
            }
            PacketProperty::Pong => {}
            PacketProperty::MtuCheck => {
                if let Some(reply) = mtu_probe_reply(bytes, self.connection_number) {
                    self.send_connected(&reply).await?;
                }
            }
            PacketProperty::Ack => {
                if let Some(sequence) = packet.sequence {
                    if let Some(channel_id) = packet.channel_id {
                        self.process_ack(channel_id, sequence, packet.payload)
                            .await?;
                    }
                }
            }
            PacketProperty::Channeled => {
                if let Some(channel_id) = packet.channel_id {
                    self.handle_channeled_packet(
                        channel_id,
                        packet.sequence.unwrap_or(0),
                        packet.payload,
                        bytes[0] & 0x80 != 0,
                        voice_received_at,
                    )
                    .await?;
                }
            }
            PacketProperty::Unreliable => {
                if let (Some(channel), Some(payload)) = (bytes.get(1).copied(), bytes.get(2..)) {
                    if let Some(diagnostics) = &self.voice_diagnostics {
                        diagnostics.receive_with_timestamp(channel, payload, voice_received_at);
                    }
                    self.observe_avatar_channel(channel, payload).await;
                }
            }
            PacketProperty::Merged => {
                let mut pos = 1;
                while pos + 2 <= bytes.len() {
                    let size = u16::from_le_bytes([bytes[pos], bytes[pos + 1]]) as usize;
                    pos += 2;
                    if size == 0 || pos + size > bytes.len() {
                        self.packet_diagnostics
                            .record(self.index, DropReason::InvalidMerged);
                        return Ok(());
                    }
                    let entry = &bytes[pos..pos + size];
                    pos += size;
                    if matches!(
                        entry
                            .first()
                            .and_then(|byte| PacketProperty::from_byte(*byte)),
                        Some(PacketProperty::Merged | PacketProperty::CompactMerged)
                    ) {
                        self.packet_diagnostics
                            .record(self.index, DropReason::InvalidMerged);
                        return Ok(());
                    }
                    // Zero-alloc fast path for Unreliable entries: the entry
                    // is already length-validated, so dispatch directly like
                    // the CompactMerged arm. Anything else (Channeled/Ack for
                    // the ACK window, Ping, ...) keeps the recursive path.
                    if entry.len() >= 2 && entry[0] & 0x1f == PacketProperty::Unreliable as u8 {
                        self.handle_unreliable_entry(entry[1], &entry[2..], voice_received_at)
                            .await;
                        continue;
                    }
                    Box::pin(self.handle_packet_with_timestamp(entry, voice_received_at)).await?;
                }
                if pos != bytes.len() {
                    self.packet_diagnostics
                        .record(self.index, DropReason::InvalidMerged);
                }
            }
            PacketProperty::CompactMerged => {
                const LONG_LENGTH_FLAG: u8 = 0x80;
                const RAW_PACKET_FLAG: u8 = 0x40;
                const CHANNEL_MASK: u8 = 0x3f;
                let mut pos = 1usize;
                while pos < bytes.len() {
                    if bytes.len() - pos < 2 {
                        self.packet_diagnostics
                            .record(self.index, DropReason::InvalidMerged);
                        return Ok(());
                    }
                    let tag = bytes[pos];
                    pos += 1;
                    let is_raw = tag & RAW_PACKET_FLAG != 0;
                    let channel = tag & CHANNEL_MASK;
                    if is_raw && channel != 0 {
                        self.packet_diagnostics
                            .record(self.index, DropReason::InvalidMerged);
                        return Ok(());
                    }
                    let payload_len = if tag & LONG_LENGTH_FLAG != 0 {
                        if bytes.len() - pos < 2 {
                            self.packet_diagnostics
                                .record(self.index, DropReason::InvalidMerged);
                            return Ok(());
                        }
                        let len = u16::from_le_bytes([bytes[pos], bytes[pos + 1]]) as usize;
                        pos += 2;
                        if len <= u8::MAX as usize {
                            self.packet_diagnostics
                                .record(self.index, DropReason::InvalidMerged);
                            return Ok(());
                        }
                        len
                    } else {
                        let len = bytes[pos] as usize;
                        pos += 1;
                        len
                    };
                    if payload_len > bytes.len() - pos {
                        self.packet_diagnostics
                            .record(self.index, DropReason::InvalidMerged);
                        return Ok(());
                    }
                    let payload = &bytes[pos..pos + payload_len];
                    pos += payload_len;
                    if is_raw {
                        if payload_len < 4 {
                            self.packet_diagnostics
                                .record(self.index, DropReason::InvalidMerged);
                            return Ok(());
                        }
                        let property = PacketProperty::from_byte(payload[0]);
                        if !matches!(
                            property,
                            Some(PacketProperty::Ack | PacketProperty::Channeled)
                        ) {
                            self.packet_diagnostics
                                .record(self.index, DropReason::InvalidMerged);
                            return Ok(());
                        }
                        Box::pin(self.handle_packet_with_timestamp(payload, voice_received_at))
                            .await?;
                    } else {
                        // Zero-alloc dispatch: the entry is already
                        // length-validated above, which is everything
                        // `parse_packet` would check for an Unreliable
                        // packet, so run the direct entry dispatch instead
                        // of synthesizing header bytes (one alloc + memcpy
                        // + re-parse + Box::pin per entry).
                        self.handle_unreliable_entry(channel, payload, voice_received_at)
                            .await;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Per-packet observer bookkeeping from `handle_packet`'s prologue, split
    /// out so merged-packet entries can run it without re-entering `handle_packet`.
    #[inline]
    fn note_received_packet(&self) {
        if self.connected.load(Ordering::Acquire) && self.in_use.load(Ordering::Acquire) {
            if let Some(session) = &self.avatar_observer {
                session.note_packet((self.index, self.connect_time), std::time::Instant::now());
            }
        }
    }

    /// Direct dispatch for an already-validated Unreliable entry, shared by
    /// the Merged/CompactMerged arms: the prologue-equivalent bookkeeping +
    /// Unreliable body, without re-entering `handle_packet` (no re-parse,
    /// no Box::pin per entry).
    #[inline]
    async fn handle_unreliable_entry(
        &self,
        channel: u8,
        payload: &[u8],
        voice_received_at: &mut Option<std::time::Instant>,
    ) {
        trace!(
            "client {} received {:?}",
            self.index,
            PacketProperty::Unreliable
        );
        self.note_received_packet();
        if let Some(diagnostics) = &self.voice_diagnostics {
            diagnostics.receive_with_timestamp(channel, payload, voice_received_at);
        }
        self.observe_avatar_channel(channel, payload).await;
    }

    pub(crate) async fn observe_avatar_channel(&self, channel: u8, payload: &[u8]) {
        if let Some(session) = &self.media_benchmark {
            session.observe(self.index, channel, payload);
        }
        if matches!(channel, channels::SCENE | channels::DIRECT_SCENE_SERVER) {
            let image_network_id = self.image_network_id.load(Ordering::Acquire);
            if let (Some(session), true) = (&self.image_benchmark, image_network_id != u16::MAX) {
                session.observe(self.index, image_network_id, payload);
            }
        }
        if channel == channels::SCENE {
            if let Some(session) = &self.scene_session {
                session.observe(payload);
            }
        }
        let Some(session) = &self.avatar_observer else {
            return;
        };
        if !session.could_own(self.index) {
            return;
        }
        let observer_position = self.pose.lock().await.position();
        if let Some(mut state) = session.lock() {
            let now = std::time::Instant::now();
            // Check after locking: a deactivated/replaced client must not reclaim ownership.
            if self.connected.load(Ordering::Acquire)
                && self.in_use.load(Ordering::Acquire)
                && session.claim(&mut state, (self.index, self.connect_time), now)
            {
                state
                    .observer
                    .observe_channel(channel, payload, observer_position, now);
            }
        }
    }

    pub(crate) fn metadata_state(&self) -> std::sync::MutexGuard<'_, Option<ServerAvatarMetadata>> {
        match self.server_avatar_metadata.lock() {
            Ok(state) => state,
            Err(poisoned) => {
                let mut state = poisoned.into_inner();
                *state = None;
                self.server_avatar_metadata.clear_poison();
                self.shared_receive_eligible.store(false, Ordering::Release);
                self.force_avatar_keyframe.store(true, Ordering::Release);
                warn!(
                    client = self.index,
                    "server metadata mutex poisoned; discarded metadata, deactivating for reconnect"
                );
                // Metadata is sent during startup, not periodically. A fresh connection
                // must obtain it again rather than leaving Unity avatar generation stalled.
                self.deactivate();
                state
            }
        }
    }

    pub(crate) fn reliable_receive_state(
        &self,
    ) -> Option<std::sync::MutexGuard<'_, ReliableReceiveState>> {
        match self.received_reliable.lock() {
            Ok(state) => Some(state),
            Err(_) => {
                // Resetting an ACK/replay window could acknowledge lost data or replay auth.
                // Fail this connection closed; a replacement has fresh protocol state.
                if self.in_use.load(Ordering::Acquire) {
                    warn!(
                        client = self.index,
                        "reliable receive mutex poisoned; deactivating connection without ACK"
                    );
                    self.deactivate();
                }
                self.ack_pending.store(false, Ordering::Relaxed);
                None
            }
        }
    }

    pub(crate) fn refresh_shared_receive_eligibility(&self) {
        let metadata_ready = self.metadata_state().is_some();
        if shared_receive_handoff_ready(self.connected.load(Ordering::Acquire), metadata_ready) {
            self.shared_receive_eligible.store(true, Ordering::Release);
        }
    }

    #[cfg(test)]
    pub(crate) async fn handle_channeled(
        &self,
        channel_id: u8,
        sequence: u16,
        payload: &[u8],
    ) -> Result<()> {
        self.handle_channeled_packet(channel_id, sequence, payload, false, &mut None)
            .await
    }

    async fn handle_channeled_packet(
        &self,
        channel_id: u8,
        sequence: u16,
        packet_payload: &[u8],
        fragmented: bool,
        voice_received_at: &mut Option<std::time::Instant>,
    ) -> Result<()> {
        let channel = channel_id / 4;
        let delivery = DeliveryMethod::from_channel_id(channel_id);
        if matches!(
            delivery,
            DeliveryMethod::ReliableOrdered | DeliveryMethod::ReliableUnordered
        ) {
            // Record first, then let the ACK flush pick the window up: `ack_window` reports what
            // has been received so far, so the sequence being handled has to be in the bitmap.
            // `mark_new` also arms the channel's dirty flag -- for duplicates too, which is
            // what lets a lost ACK recover -- and the flush sends one datagram per armed
            // channel rather than one per received packet.
            let Some(is_new) = self
                .reliable_receive_state()
                .map(|mut state| state.mark_new(channel_id, sequence))
            else {
                return Ok(());
            };
            self.ack_pending.store(true, Ordering::Relaxed);
            if !is_new {
                trace!(
                    "client {} suppressed duplicate reliable packet channel_id={} sequence={}",
                    self.index,
                    channel_id,
                    sequence
                );
                return Ok(());
            }
        }

        let mut assembled = None;
        if fragmented {
            let fragment_result = self.fragment_reassembler.lock().unwrap().push(
                channel_id,
                packet_payload,
                std::time::Instant::now(),
            );
            match fragment_result {
                FragmentResult::Complete(bytes) => assembled = Some(bytes),
                FragmentResult::Pending => return Ok(()),
                FragmentResult::Duplicate => {
                    if let Some(session) = &self.image_benchmark {
                        session.note_fragment_duplicate();
                    }
                    return Ok(());
                }
                FragmentResult::Invalid => {
                    warn!(client=self.index, channel_id, sequence, reason=?self.fragment_reassembler.lock().unwrap().last_error(), header=?packet_payload.get(..6), "invalid reliable fragment assembly; deactivating connection");
                    if let Some(session) = &self.image_benchmark {
                        session.note_fragment_error();
                    }
                    // Reliable fragments have already been ACKed by this point. Dropping
                    // malformed or timed-out assembly state would strand a message forever.
                    self.deactivate();
                    return Ok(());
                }
            }
        }
        let payload = assembled.as_deref().unwrap_or(packet_payload);

        if let Some(session) = &self.media_benchmark {
            session.observe(self.index, channel, payload);
        }

        // Count reliable voice only after its transport sequence has passed the
        // existing duplicate/window checks. Unreliable receive paths are counted
        // at their dispatch points because they have no transport deduplication.
        if let Some(diagnostics) = &self.voice_diagnostics {
            diagnostics.receive_with_timestamp(channel, payload, voice_received_at);
        }

        if matches!(channel, channels::SCENE | channels::DIRECT_SCENE_SERVER) {
            if let (Some(session), Some(network_id)) = (
                &self.image_benchmark,
                (self.image_network_id.load(Ordering::Acquire) != u16::MAX)
                    .then(|| self.image_network_id.load(Ordering::Relaxed)),
            ) {
                session.observe(self.index, network_id, payload);
            }
        }
        if channel == channels::SCENE {
            if let Some(session) = &self.scene_session {
                session.observe(payload);
            }
        }
        if channel == channels::STORAGE {
            if let Some(session) = &self.persistence_session {
                session.observe(self, payload).await;
            }
        }
        match channel {
            channels::NET_ID_ASSIGN => {
                if let Ok(message) = <ServerNetIdMessage as BasisDeserialize>::deserialize(
                    &mut NetReader::new(payload),
                ) {
                    self.observe_image_network_id(message);
                }
            }
            channels::NET_ID_ASSIGNS => {
                if let Some(messages) = read_server_net_id_assignments(payload) {
                    for message in messages {
                        self.observe_image_network_id(message);
                    }
                }
            }
            channels::AUTH_IDENTITY => {
                // The server challenge is cleartext. A new reliable sequence must
                // never restart an established key's nonce/counter stream.
                if self.protocol_version.load(Ordering::Acquire) != LEGACY_SERVER_VERSION
                    && self.sealed_outbound.lock().unwrap().is_some()
                {
                    return Ok(());
                }
                let mut reader = NetReader::new(payload);
                let nonce = BytesMessage::deserialize(&mut reader)?.data;
                if self.protocol_version.load(Ordering::Acquire) == LEGACY_SERVER_VERSION {
                    anyhow::ensure!(
                        nonce.len() == 32 && reader.remaining() == 0,
                        "malformed protocol-55 DID challenge"
                    );
                    let response = self.identity.response_payload(&nonce)?;
                    self.send_reliable_ordered(channels::AUTH_IDENTITY, &response)
                        .await?;
                    return Ok(());
                }
                let server_key = BytesMessage::deserialize(&mut reader)?.data;
                let server_uuid = String::from_utf8(BytesMessage::deserialize(&mut reader)?.data)?;
                anyhow::ensure!(
                    nonce.len() >= 32 && server_key.len() == 32 && reader.remaining() == 0,
                    "malformed protocol-56 DID login challenge"
                );
                let server_public: [u8; 32] = server_key.try_into().expect("length checked");
                let shared = StaticSecret::from(self.connection_secret)
                    .diffie_hellman(&PublicKey::from(server_public));
                anyhow::ensure!(shared.as_bytes() != &[0u8; 32], "invalid server X25519 key");
                let mut salt = [0u8; 64];
                salt[..32].copy_from_slice(&self.connection_public);
                salt[32..].copy_from_slice(&server_public);
                let mut key = [0u8; 32];
                Hkdf::<Sha256>::new(Some(&salt), shared.as_bytes())
                    .expand(b"basis-server-link-v1-c2s", &mut key)
                    .map_err(|_| anyhow!("cannot derive client-to-server key"))?;
                let transcript = did_login_transcript(
                    &self.identity.did_key(),
                    &server_uuid,
                    &nonce,
                    &self.connection_public,
                    &server_public,
                    &self.connection_payload_hash.lock().unwrap(),
                )?;
                let response = self.identity.response_payload(&transcript)?;
                {
                    let mut outbound = self.sealed_outbound.lock().unwrap();
                    // Concurrent receive paths may have processed another challenge
                    // while this transcript was being built. Install the key once.
                    if outbound.is_some() {
                        return Ok(());
                    }
                    *outbound = Some((key, 0));
                }
                self.send_reliable_ordered(channels::AUTH_IDENTITY, &response)
                    .await?;
            }
            channels::META_DATA => match parse_server_avatar_metadata(payload) {
                Ok(metadata) => {
                    if self.avatar_observer.is_some() {
                        info!(
                            "observer client {} received avatar metadata: interval_ms={} base_multiplier={} distance_increase={} slowest_seconds={} uplink_delta={}",
                            self.index,
                            metadata.sync_interval_ms,
                            metadata.base_multiplier,
                            metadata.increase_rate,
                            metadata.slowest_send_rate_secs,
                            metadata.uplink_delta_enabled,
                        );
                    }
                    *self.metadata_state() = Some(metadata);
                    self.refresh_shared_receive_eligibility();
                }
                Err(err) => warn!(
                    "client {} could not parse server avatar metadata: {err}",
                    self.index
                ),
            },
            channels::DELTA_AVATAR
                if payload.first() == Some(&channels::DELTA_CONTROL_UPLINK_KEYFRAME_REQUEST) =>
            {
                self.force_avatar_keyframe.store(true, Ordering::Release);
            }
            channels::DELTA_AVATAR => {}
            channels::CREATE_REMOTE_PLAYER
            | channels::CREATE_REMOTE_PLAYERS_FOR_NEW_PEER
            | channels::DISCONNECTION
            | channels::PLAYER_AVATAR_VERY_LOW
            | channels::PLAYER_AVATAR_VERY_LOW_ADDITIONAL
            | channels::PLAYER_AVATAR_LOW
            | channels::PLAYER_AVATAR_LOW_ADDITIONAL
            | channels::PLAYER_AVATAR_MEDIUM
            | channels::PLAYER_AVATAR_MEDIUM_ADDITIONAL
            | channels::PLAYER_AVATAR_HIGH
            | channels::PLAYER_AVATAR_HIGH_ADDITIONAL
            | channels::PLAYER_AVATAR_VERY_LOW_LARGE
            | channels::PLAYER_AVATAR_VERY_LOW_ADDITIONAL_LARGE
            | channels::PLAYER_AVATAR_LOW_LARGE
            | channels::PLAYER_AVATAR_LOW_ADDITIONAL_LARGE
            | channels::PLAYER_AVATAR_MEDIUM_LARGE
            | channels::PLAYER_AVATAR_MEDIUM_ADDITIONAL_LARGE
            | channels::PLAYER_AVATAR_HIGH_LARGE
            | channels::PLAYER_AVATAR_HIGH_ADDITIONAL_LARGE
            | channels::COMPRESSED_AVATAR_BUNDLE
            | channels::SERVER_LIBRARY => {}
            _ => {}
        }
        Ok(())
    }

    /// Acknowledge every channel whose receive window has changed since the last ACK.
    ///
    /// This is LiteNetLib's batching: the C# sets `_mustSendAcks` on arrival and flushes the
    /// accumulated window from `SendNextPackets` on the network update tick, so a burst of
    /// reliable packets costs one ACK rather than one per packet. The bytes are identical either
    /// way -- a full window with the same window start -- so this changes volume, not protocol.
    ///
    /// Windows are rendered under the lock and sent outside it, so a slow socket write never
    /// blocks packet reception.
    pub(crate) async fn flush_acks(&self) -> Result<()> {
        let pending = {
            let Some(mut received) = self.reliable_receive_state() else {
                return Ok(());
            };
            received
                .take_dirty_channels()
                .into_iter()
                .filter_map(|channel_id| {
                    received
                        .ack_window(channel_id)
                        .map(|window| (channel_id, window))
                })
                .collect::<Vec<_>>()
        };
        for (channel_id, (window_start, bits)) in pending {
            let mut packet = Vec::with_capacity(4 + bits.len());
            packet.push(PacketProperty::Ack as u8 | (self.connection_number << 5));
            packet.extend_from_slice(&window_start.to_le_bytes());
            packet.push(channel_id);
            packet.extend_from_slice(&bits);
            self.send_connected(&packet).await?;
        }
        Ok(())
    }

    pub(crate) async fn send_pong(&self, sequence: u16) -> Result<()> {
        let mut writer = NetWriter::with_capacity(11);
        writer.put_u8(PacketProperty::Pong as u8 | (self.connection_number << 5));
        writer.put_u16(sequence);
        writer.put_i64(dotnet_utc_ticks());
        self.send_connected(&writer.into_vec()).await?;
        Ok(())
    }

    pub(crate) async fn send_ping(&self) -> Result<()> {
        if !self.connected.load(Ordering::Relaxed) {
            return Ok(());
        }
        let sequence = self.ping_sequence.fetch_add(1, Ordering::SeqCst);
        let mut writer = NetWriter::with_capacity(3);
        writer.put_u8(PacketProperty::Ping as u8 | (self.connection_number << 5));
        writer.put_u16(sequence);
        self.send_connected(&writer.into_vec()).await?;
        Ok(())
    }

    pub(crate) async fn process_ack(
        &self,
        channel_id: u8,
        ack_window_start: u16,
        ack_bits: &[u8],
    ) -> Result<()> {
        if ack_bits.len() != (DEFAULT_WINDOW_SIZE - 1) / 8 + 2 {
            self.packet_diagnostics
                .record(self.index, DropReason::InvalidAckSize);
            return Ok(());
        }
        let mut pending = self.pending_reliable.lock().await;
        let Some(local_window_start) = pending
            .iter()
            .filter(|item| item.channel_id == channel_id)
            .find_map(|item| item.sequence)
        else {
            drop(pending);
            return self.pump_reliable_window().await;
        };
        // LiteNetLib `ReliableChannel.ProcessAck` bounds check: the window start must be a legal
        // sequence and within one window ahead of our own oldest unacknowledged packet.
        if ack_window_start >= MAX_SEQUENCE {
            return Ok(());
        }
        let window_rel = relative_sequence(local_window_start, ack_window_start);
        if window_rel < 0 || window_rel as usize >= DEFAULT_WINDOW_SIZE {
            return Ok(());
        }
        pending.retain(|item| {
            if item.channel_id != channel_id {
                return true;
            }
            let Some(sequence) = item.sequence else {
                return true;
            };
            // LiteNetLib stops scanning once a pending sequence is 128 or more ahead of this
            // ACK window. The bitmap repeats every 128 sequences, so omitting this bound lets
            // a delayed old ACK alias and release newer packets.
            let relative = relative_sequence(sequence, ack_window_start);
            // ACK bits are absolute -- `sequence % DEFAULT_WINDOW_SIZE` -- not offsets from the
            // window start. That is what the server sends, matching LiteNetLib.
            let pos = sequence as usize % DEFAULT_WINDOW_SIZE;
            let acked = relative < DEFAULT_WINDOW_SIZE as i32
                && ack_bits
                    .get(pos / 8)
                    .map(|b| (b & (1 << (pos % 8))) != 0)
                    .unwrap_or(false);
            !acked
        });
        self.pending_reliable_active
            .store(!pending.is_empty(), Ordering::Relaxed);
        drop(pending);
        self.pump_reliable_window().await
    }

    pub(crate) async fn maintenance_loop(self: Arc<Self>) {
        // Ticks at LiteNetLib's network update rate rather than the old 100 ms maintenance
        // period, because that is what bounds how long a received packet waits for its ACK.
        // ACKs have to go out promptly: the sender's window is only 128 deep and refills no
        // faster than we acknowledge, so a 100 ms flush cadence would throttle throughput
        // rather than batch it. The slower work is derived from the tick count so its period
        // is unchanged. Everything except the ACK flush is gated, so the extra ticks are a
        // timer wake and one relaxed atomic load.
        let mut tick = time::interval(ACK_FLUSH_INTERVAL);
        tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut ticks = 0usize;
        loop {
            tick.tick().await;
            if !self.in_use.load(Ordering::Relaxed) {
                break;
            }
            ticks = ticks.wrapping_add(1);

            // One ACK per channel whose window changed, however many packets arrived since.
            if self.ack_pending.swap(false, Ordering::Relaxed) {
                let _ = self.flush_acks().await;
            }

            if ticks.is_multiple_of(RESEND_INTERVAL_TICKS)
                && self.pending_reliable_active.load(Ordering::Relaxed)
            {
                let _ = self.resend_reliable().await;
            }

            if ticks.is_multiple_of(PING_INTERVAL_TICKS) {
                let _ = self.send_ping().await;
            }
        }
    }

    pub(crate) async fn resend_reliable(&self) -> Result<()> {
        if !self.connected.load(Ordering::Relaxed) {
            return Ok(());
        }

        // Reserve due packets while holding the queue lock, but never await a socket operation
        // while holding it. This lets an ACK remove packets while a resend batch is in flight.
        let now = SystemTime::now();
        let due = {
            let mut pending = self.pending_reliable.lock().await;
            if pending.is_empty() {
                self.pending_reliable_active.store(false, Ordering::Relaxed);
                return Ok(());
            }

            let mut due = Vec::new();
            for item in pending.iter_mut() {
                let should_send = item.sequence.is_some()
                    && item
                        .last_sent
                        .and_then(|sent| now.duration_since(sent).ok())
                        .map(|elapsed| elapsed >= Duration::from_millis(150))
                        .unwrap_or(true);
                if should_send {
                    // Mark before sending so another maintenance pass cannot select the same
                    // packet while this pass is awaiting the UDP write.
                    item.last_sent = Some(now);
                    due.push(item.clone());
                }
            }
            due
        };

        for item in due {
            if let Err(err) = self.send_connected(&item.bytes).await {
                // Keep failed packets immediately eligible for the next retry. The full message
                // remains in the queue, including fragments that were not reached yet.
                let mut pending = self.pending_reliable.lock().await;
                if let Some(current) = pending.iter_mut().find(|current| {
                    current.channel_id == item.channel_id
                        && current.sequence == item.sequence
                        && current.bytes == item.bytes
                }) {
                    current.last_sent = None;
                }
                return Err(err);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod net_id_batch_tests {
    use super::*;
    use basis_protocol::messages::{
        BasisSerialize, NetIdMessage, ServerUniqueIdMessages, UshortUniqueIdMessage,
    };

    #[test]
    fn parses_batched_network_id_assignments() {
        let expected = vec![
            ServerNetIdMessage {
                net_id_message: NetIdMessage {
                    player_id: "BasisImagePickupManager".into(),
                },
                ushort_unique_id_message: UshortUniqueIdMessage {
                    unique_id_ushort: 23,
                },
            },
            ServerNetIdMessage {
                net_id_message: NetIdMessage {
                    player_id: "another-manager".into(),
                },
                ushort_unique_id_message: UshortUniqueIdMessage {
                    unique_id_ushort: 42,
                },
            },
        ];
        let mut writer = NetWriter::new();
        ServerUniqueIdMessages {
            messages: expected.clone(),
        }
        .serialize(&mut writer)
        .unwrap();
        assert_eq!(
            read_server_net_id_assignments(writer.as_slice()).unwrap(),
            expected
        );
        assert!(
            read_server_net_id_assignments(&writer.as_slice()[..writer.as_slice().len() - 1])
                .is_none()
        );
    }
}
