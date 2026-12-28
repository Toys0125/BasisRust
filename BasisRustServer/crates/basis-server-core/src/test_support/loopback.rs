//! Loopback fixtures shared by the library and integration test binaries.
//! Only use public server APIs here. Private fixtures live in test_support/mod.rs.
use crate::{ServerConfig, ServerState};
use anyhow::Context;
use basis_protocol::{
    application::NetworkApplication,
    channels,
    io::{NetReader, NetWriter},
    messages::{
        AdminRequest, AdminRequestMode, BasisDeserialize, BasisSerialize, BytesMessage,
        ClientAvatarChangeMessage, ClientMetaDataMessage, LocalAvatarSyncMessage, ReadyMessage,
    },
    version::{LITENETLIB_PROTOCOL_ID, SERVER_VERSION},
};
use basis_transport::{
    framing::{
        next_merged_entry, COMPACT_CHANNEL_MASK, COMPACT_LONG_LENGTH_FLAG, COMPACT_RAW_PACKET_FLAG,
    },
    wire::{
        build_ack_packet, build_reliable_sequenced_ack, parse_packet, reliable_ordered_parts,
        ACK_BITMAP_SIZE,
    },
    DeliveryMethod, OutboundSeal, PacketProperty, PeerId, PeerSession, TransportHandle,
    DEFAULT_WINDOW_SIZE, MAX_SEQUENCE,
};
use ed25519_dalek::{Signer, SigningKey};
use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::PathBuf,
    time::Duration,
};
use tokio::{net::UdpSocket, sync::oneshot};
use x25519_dalek::{PublicKey, StaticSecret};

pub(crate) fn loopback_config() -> ServerConfig {
    ServerConfig {
        has_file_support: false,
        use_auth: false,
        override_auto_discovery_of_ipv: true,
        ipv4_address: "127.0.0.1".into(),
        set_port: 0,
        ..ServerConfig::default()
    }
}

pub(crate) async fn start_test_server(
    config: ServerConfig,
) -> (ServerState, oneshot::Sender<()>, PathBuf) {
    let dir = std::env::temp_dir().join(format!("basis-server-test-{}", uuid::Uuid::new_v4()));
    let (state, shutdown) = ServerState::start(config, &dir).await.unwrap();
    (state, shutdown, dir)
}

pub(crate) async fn test_server(files: bool) -> (ServerState, oneshot::Sender<()>, PathBuf) {
    start_test_server(ServerConfig {
        has_file_support: files,
        use_auth_identity: false,
        ..loopback_config()
    })
    .await
}

pub(crate) fn ready_message(uuid: &str, display_name: &str) -> ReadyMessage {
    ReadyMessage {
        player_meta_data_message: ClientMetaDataMessage {
            player_uuid: uuid.into(),
            player_display_name: display_name.into(),
            player_platform: "linux".into(),
        },
        client_avatar_change_message: ClientAvatarChangeMessage {
            load_mode: 0,
            byte_array: Vec::new(),
            local_avatar_index: 0,
            arm_scale: 1.0,
            leg_scale: 1.0,
            torso_scale: 1.0,
        },
        local_avatar_sync_message: LocalAvatarSyncMessage::empty_high(),
    }
}

pub(crate) const LOOPBACK: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
const CONNECT_TIME: i64 = 1;

pub(super) fn connect_request(stamp: i64) -> NetWriter {
    let mut writer = NetWriter::new();
    writer.put_u8(PacketProperty::ConnectRequest as u8);
    writer.put_i32(LITENETLIB_PROTOCOL_ID);
    writer.put_i64(stamp);
    writer.put_i32(0);
    writer.put_u8(16);
    writer.put_bytes(&[0; 16]);
    writer
}

pub(super) async fn send_connect_request(
    transport: &TransportHandle,
    bind: SocketAddr,
    request: &NetWriter,
) -> UdpSocket {
    let socket = UdpSocket::bind(bind).await.unwrap();
    socket
        .connect(transport.local_addr().unwrap())
        .await
        .unwrap();
    socket.send(request.as_slice()).await.unwrap();
    socket
}

pub(crate) fn session_for_uuid(state: &ServerState, uuid: &str) -> (PeerId, PeerSession) {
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

pub(crate) fn client_did(key: &SigningKey) -> String {
    basis_protocol::did::did_key_from_verifying_key(&key.verifying_key())
}

/// Reserve the ordered sequences for one message. Each loopback peer has a
/// single sender per channel, so the first sequence also identifies the assembly.
pub(crate) fn reliable_datagrams<'a>(
    channel_id: u8,
    payload: &'a [u8],
    next: &mut u16,
) -> impl ExactSizeIterator<Item = (u16, Vec<u8>)> + 'a {
    let first = *next;
    let parts = reliable_ordered_parts(payload, move || first).expect("loopback fragment count");
    *next = first.wrapping_add(parts.len() as u16) % MAX_SEQUENCE;
    parts.enumerate().map(move |(index, part)| {
        let sequence = first.wrapping_add(index as u16) % MAX_SEQUENCE;
        (sequence, part.encode(0, channel_id, sequence))
    })
}

pub(crate) struct Client {
    pub(crate) socket: UdpSocket,
    pending: Vec<(u8, Vec<u8>)>,
    received: HashSet<(u8, u16)>,
    sequences: HashMap<u8, u16>,
    fragments: HashMap<(u8, u16), Vec<Option<Vec<u8>>>>,
    uuid: String,
    secret: StaticSecret,
    public: [u8; 32],
    payload_hash: [u8; 32],
    outbound: Option<OutboundSeal>,
}

impl Client {
    pub(crate) async fn connect(state: &ServerState, uuid: &str) -> Self {
        let mut client = Self::connect_pending(state, uuid).await;
        client
            .receive(|channel, _| channel == channels::META_DATA)
            .await;
        client
    }

    pub(crate) async fn connect_pending(state: &ServerState, uuid: &str) -> Self {
        Self::connect_pending_with_auth(state, uuid, &[]).await
    }

    pub(crate) async fn connect_pending_with_auth(
        state: &ServerState,
        uuid: &str,
        auth: &[u8],
    ) -> Self {
        Self::connect_pending_with_contract(state, uuid, auth, SERVER_VERSION, None).await
    }

    pub(crate) async fn connect_pending_with_contract(
        state: &ServerState,
        uuid: &str,
        auth: &[u8],
        version: u16,
        application: Option<(&str, &str)>,
    ) -> Self {
        let mut writer = connect_request(CONNECT_TIME);
        writer.put_u16(version);
        {
            let config = state.config.read();
            let (company, product) =
                application.unwrap_or((&config.company_name, &config.product_name));
            NetworkApplication::write(&mut writer, company, product).unwrap();
        }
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
        ready_message(uuid, "Original")
            .serialize(&mut writer)
            .unwrap();
        let payload_hash =
            basis_protocol::login::connection_payload_hash(&writer.as_slice()[payload_start..]);
        let socket = send_connect_request(&state.transport, LOOPBACK, &writer).await;
        Self {
            socket,
            uuid: uuid.to_string(),
            secret,
            public,
            payload_hash,
            outbound: None,
            pending: Vec::new(),
            received: HashSet::new(),
            sequences: HashMap::new(),
            fragments: HashMap::new(),
        }
    }

    pub(crate) async fn answer_identity(&mut self, key: &SigningKey) -> Vec<u8> {
        let challenge = self.receive_identity_challenge().await;
        let signature = key.sign(&challenge);
        self.send_identity_response(signature.to_bytes().to_vec())
            .await;
        challenge
    }

    pub(crate) async fn receive_identity_challenge(&mut self) -> Vec<u8> {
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
        let key = basis_protocol::login::derive_uplink_key(
            shared.as_bytes(),
            &self.public,
            &server_public,
        )
        .unwrap();
        self.outbound = Some(OutboundSeal::new(&key));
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

    pub(crate) async fn send_identity_response(&mut self, signature: Vec<u8>) {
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

    pub(crate) async fn receive_disconnect(&mut self) -> Vec<u8> {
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

    pub(crate) async fn disconnect(&mut self) {
        let mut writer = NetWriter::new();
        writer.put_u8(PacketProperty::Disconnect as u8);
        writer.put_i64(CONNECT_TIME);
        self.send_datagram(writer.as_slice()).await;
    }

    pub(crate) async fn send_datagram(&mut self, packet: &[u8]) {
        let sealed = self
            .outbound
            .as_mut()
            .map(|seal| seal.seal_datagram(packet).unwrap());
        self.socket
            .send(sealed.as_deref().unwrap_or(packet))
            .await
            .unwrap();
    }

    pub(crate) async fn send(&mut self, channel: u8, payload: &[u8], reliable: bool) {
        if reliable {
            let id = DeliveryMethod::channel_id(channel, DeliveryMethod::ReliableOrdered);
            let next = self.sequences.entry(channel).or_default();
            for (_, packet) in reliable_datagrams(id, payload, next) {
                self.send_datagram(&packet).await;
            }
        } else {
            let mut writer = NetWriter::with_capacity(payload.len() + 2);
            writer.put_u8(PacketProperty::Unreliable as u8);
            writer.put_u8(channel);
            writer.put_bytes(payload);
            self.send_datagram(writer.as_slice()).await;
        }
    }

    pub(crate) async fn receive(&mut self, matches: impl Fn(u8, &[u8]) -> bool) -> Vec<u8> {
        tokio::time::timeout(Duration::from_secs(2), self.receive_inner(matches))
            .await
            .expect("expected client payload did not arrive")
    }

    pub(crate) async fn ack(&mut self, channel_id: u8, sequence: u16) {
        if DeliveryMethod::from_channel_id(channel_id) == DeliveryMethod::ReliableSequenced {
            self.send_datagram(&build_reliable_sequenced_ack(0, channel_id, sequence))
                .await;
            return;
        }
        let mut bits = [0; ACK_BITMAP_SIZE];
        let bit = sequence as usize % DEFAULT_WINDOW_SIZE;
        bits[bit / 8] |= 1 << (bit % 8);
        let ack = build_ack_packet(0, channel_id, sequence - bit as u16, &bits);
        self.send_datagram(&ack).await;
    }

    pub(crate) async fn receive_inner(&mut self, matches: impl Fn(u8, &[u8]) -> bool) -> Vec<u8> {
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

pub(crate) type Frame = (u8, Option<(u8, u16)>, Vec<u8>, Option<(u16, u16, u16)>);

pub(crate) fn unpack(packet: &[u8], frames: &mut Vec<Frame>) {
    unpack_with_controls(packet, frames, &mut Vec::new()).expect("well-formed loopback packet");
}

/// This diagnostic reader also accepts nested control packets produced by
/// legacy test captures. Live transport restricts compact raw tags to ACK and
/// Channeled packets. Decode data and control traffic in one traversal.
pub(crate) fn unpack_with_controls<'a>(
    packet: &'a [u8],
    frames: &mut Vec<Frame>,
    controls: &mut Vec<&'a [u8]>,
) -> anyhow::Result<()> {
    let Some(&first) = packet.first() else {
        return Ok(());
    };
    match PacketProperty::from_byte(first) {
        Some(PacketProperty::Channeled) => {
            let header = parse_packet(packet).context("short channeled packet")?;
            let channel = header.channel_id.context("missing channel")?;
            let mut reader = NetReader::new(header.payload);
            let fragment = if first & 128 != 0 {
                Some((reader.get_u16()?, reader.get_u16()?, reader.get_u16()?))
            } else {
                None
            };
            frames.push((
                channel / 4,
                Some((channel, header.sequence.context("missing sequence")?)),
                reader.get_bytes(reader.remaining())?.to_vec(),
                fragment,
            ));
        }
        Some(PacketProperty::Unreliable) => {
            anyhow::ensure!(packet.len() >= 2, "missing unreliable channel");
            frames.push((packet[1], None, packet[2..].to_vec(), None));
        }
        Some(
            PacketProperty::Ack
            | PacketProperty::Ping
            | PacketProperty::Pong
            | PacketProperty::Disconnect,
        ) => controls.push(packet),
        Some(PacketProperty::Merged) => {
            let mut entries = &packet[1..];
            while !entries.is_empty() {
                let entry = next_merged_entry(&mut entries).context("truncated merged entry")?;
                unpack_with_controls(entry, frames, controls)?;
            }
        }
        Some(PacketProperty::CompactMerged) => {
            let mut reader = NetReader::new(&packet[1..]);
            while reader.remaining() != 0 {
                let tag = reader.get_u8()?;
                let size = if tag & COMPACT_LONG_LENGTH_FLAG != 0 {
                    reader.get_u16()? as usize
                } else {
                    reader.get_u8()? as usize
                };
                let payload = reader.get_bytes(size)?;
                if tag & COMPACT_RAW_PACKET_FLAG != 0 {
                    unpack_with_controls(payload, frames, controls)?;
                } else {
                    frames.push((tag & COMPACT_CHANNEL_MASK, None, payload.to_vec(), None));
                }
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn admin_mode(payload: &[u8], mode: AdminRequestMode) -> bool {
    payload.first() == Some(&(mode as u8))
}

impl Client {
    pub(crate) async fn admin(
        &mut self,
        mode: AdminRequestMode,
        payload: impl FnOnce(&mut NetWriter),
    ) {
        let mut writer = NetWriter::new();
        AdminRequest { mode }.serialize(&mut writer).unwrap();
        payload(&mut writer);
        self.send(channels::ADMIN, writer.as_slice(), true).await;
    }
}
