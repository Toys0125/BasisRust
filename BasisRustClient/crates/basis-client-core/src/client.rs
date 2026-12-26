mod state;

use self::state::{AvatarSimState, ClientHooks, TransportState};
use crate::auth::{AuthSession, LoginRejection};
use crate::avatar::{
    parse_server_avatar_metadata, shared_receive_handoff_ready, ServerAvatarMetadata,
};
use crate::config::Config;
use crate::net::mtu_probe_reply;
use crate::net::{
    any_local_addr, bind_udp_socket, configure_load_sink_socket, resolve_addr,
    socket_address_bytes, ReceivePolicy,
};
use crate::packet_diagnostics::DropReason;
use crate::transport::{
    parse_packet, FragmentResult, ReliableReceiveState, ReliableSend, ACK_FLUSH_INTERVAL,
    PING_INTERVAL_TICKS, RESEND_INTERVAL_TICKS,
};
use anyhow::{anyhow, Result};
use basis_protocol::channels;
use basis_protocol::io::{NetReader, NetWriter};
use basis_protocol::messages::{
    BasisDeserialize, ReadyMessage, ServerNetIdMessage, ServerUniqueIdMessages,
};
use basis_protocol::version::LITENETLIB_PROTOCOL_ID;
use basis_transport::framing::{next_compact_entry, next_merged_entry, CompactEntry};
use basis_transport::wire::{
    build_ping_packet, build_pong_packet, dotnet_utc_ticks, parse_ack_header,
    reliable_window_capacity, AckBitmapFilter, AckHeader, DeliveryMethod, PacketProperty,
    ParsedPacket, ACK_PACKET_SIZE, LITENETLIB_CHANNELED_HEADER_SIZE,
    LITENETLIB_FRAGMENTED_HEADER_SIZE, LITENETLIB_FRAGMENT_HEADER_SIZE, LITENETLIB_INITIAL_MTU,
    LITENETLIB_UNRELIABLE_HEADER_SIZE, MAX_SEQUENCE, RELIABLE_FRAGMENT_PAYLOAD_SIZE,
};
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::net::UdpSocket;
use tokio::time;
use tracing::{debug, info, trace, warn};
use x25519_dalek::StaticSecret;

pub(crate) const OBSERVER_CANDIDATE_COUNT: usize = 3;

#[derive(Debug)]
pub(crate) struct BasisClient {
    pub(crate) index: usize,
    pub(crate) transport: TransportState,
    pub(crate) auth: AuthSession,
    pub(crate) avatar: AvatarSimState,
    pub(crate) hooks: ClientHooks,
}

impl BasisClient {
    pub(crate) fn new(
        index: usize,
        config: &Config,
        socket: UdpSocket,
        server_addr: SocketAddr,
        connect_time: i64,
        spawn_base: [f32; 3],
        auth: AuthSession,
    ) -> Self {
        Self {
            index,
            transport: TransportState::new(index, socket, server_addr, connect_time),
            auth,
            avatar: AvatarSimState::new(spawn_base),
            hooks: ClientHooks::new(index, config),
        }
    }

    fn observe_image_network_id(&self, message: ServerNetIdMessage) {
        if message.net_id_message.player_id != crate::image_benchmark::IMAGE_MANAGER_IDENTIFIER {
            return;
        }
        let previous = self.hooks.image_network_id.swap(
            message.ushort_unique_id_message.unique_id_ushort,
            Ordering::AcqRel,
        );
        if previous == u16::MAX {
            if let Some(session) = &self.hooks.image_benchmark {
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
        let connect_time = dotnet_utc_ticks();
        let auth = AuthSession::new(StaticSecret::random());
        ready.player_meta_data_message.player_uuid = auth.identity.did_key();
        let client = Arc::new(Self::new(
            index,
            config,
            socket,
            server_addr,
            connect_time,
            spawn_base,
            auth,
        ));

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
        let payload = self
            .auth
            .begin_login(config, ready, &self.transport.in_use)?;
        let request = self.make_connect_request(&payload);
        self.send_connected(&request).await?;
        debug!(
            "client {} sent connect request to {}",
            self.index, self.transport.server_addr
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

    pub(crate) async fn send_connected(&self, bytes: &[u8]) -> Result<()> {
        let datagram = self.auth.seal_connected(bytes)?;
        self.transport
            .socket
            .send(datagram.as_deref().unwrap_or(bytes))
            .await?;
        Ok(())
    }

    pub(crate) fn make_connect_request(&self, payload: &[u8]) -> Vec<u8> {
        let addr_bytes = socket_address_bytes(self.transport.server_addr);
        let mut writer = NetWriter::with_capacity(18 + addr_bytes.len() + payload.len());
        writer
            .put_u8(PacketProperty::ConnectRequest as u8 | (self.transport.connection_number << 5));
        writer.put_i32(LITENETLIB_PROTOCOL_ID);
        writer.put_i64(self.transport.connect_time);
        writer.put_i32(self.transport.local_peer_id);
        writer.put_u8(addr_bytes.len() as u8);
        writer.put_bytes(&addr_bytes);
        writer.put_bytes(payload);
        writer.into_vec()
    }

    pub(crate) fn stop_receive_loop(&self) {
        // A UDP recv future otherwise keeps this Arc (and its socket FD) alive indefinitely when
        // a connection attempt is replaced without receiving a final server packet.
        self.transport.receive_shutdown.notify_one();
    }

    pub(crate) fn deactivate(&self) {
        self.transport.in_use.store(false, Ordering::SeqCst);
        if self.transport.connected.swap(false, Ordering::SeqCst) {
            if let Some(session) = &self.hooks.image_benchmark {
                session.note_disconnect(self.index);
            }
        }
        if let Some(session) = &self.hooks.persistence_session {
            session.cancel(self.index, self.transport.connect_time);
        }
        if let Some(session) = &self.hooks.avatar_observer {
            session.release((self.index, self.transport.connect_time));
        }
        let drops = self.hooks.packet_diagnostics.snapshot();
        if drops.iter().any(|count| *count != 0) {
            debug!(client = self.index, ?drops, "packet drop counts: empty, unknown_property, short_header, invalid_ack_size, invalid_merged, shared_handoff_full");
        }
        self.stop_receive_loop();
    }

    pub(crate) async fn disconnect(&self) {
        self.deactivate();
        info!("client {} called disconnect", self.index);
        let mut packet = NetWriter::with_capacity(9);
        packet.put_u8(PacketProperty::Disconnect as u8 | (self.transport.connection_number << 5));
        packet.put_i64(self.transport.connect_time);
        let _ = self.send_connected(&packet.into_vec()).await;
        info!("client {} worker thread stopped", self.index);
    }

    pub(crate) async fn send_unreliable(&self, channel: u8, payload: &[u8]) -> Result<()> {
        if !self.transport.connected.load(Ordering::Relaxed) {
            return Ok(());
        }
        let mut packet = Vec::with_capacity(LITENETLIB_UNRELIABLE_HEADER_SIZE + payload.len());
        packet.push(PacketProperty::Unreliable as u8 | (self.transport.connection_number << 5));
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
        self.avatar.pose.lock().await.position()
    }

    pub(crate) async fn remote_peer_id(&self) -> Option<u16> {
        let id = *self.transport.remote_peer_id.lock().await;
        id.and_then(|id| {
            if (0..=u16::MAX as i32).contains(&id) {
                Some(id as u16)
            } else {
                None
            }
        })
    }

    pub(crate) async fn mark_reliable_sent(&self, sent: &ReliableSend, sent_at: SystemTime) {
        let mut pending = self.transport.pending_reliable.lock().await;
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
            let sequence =
                self.transport.reliable_sequences[channel].load(Ordering::Relaxed) % MAX_SEQUENCE;
            next[channel] = sequence;
            capacity[channel] = reliable_window_capacity(sequence, oldest[channel]);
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
                self.transport.reliable_sequences[channel].store(next[channel], Ordering::Relaxed);
            }
        }
        promoted
    }

    pub(crate) async fn pump_reliable_window(&self) -> Result<()> {
        if !self.transport.connected.load(Ordering::Relaxed) {
            return Ok(());
        }
        let promoted = {
            let mut pending = self.transport.pending_reliable.lock().await;
            let promoted = self.promote_reliable_window(&mut pending);
            self.transport
                .pending_reliable_active
                .store(!pending.is_empty(), Ordering::Relaxed);
            promoted
        };
        for (index, packet) in promoted.iter().enumerate() {
            if let Err(err) = self.send_connected(&packet.bytes).await {
                let mut pending = self.transport.pending_reliable.lock().await;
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
        if !self.transport.connected.load(Ordering::Relaxed) {
            return Ok(());
        }

        let channel_id = DeliveryMethod::channel_id(channel, DeliveryMethod::ReliableOrdered);
        let mut packets = Vec::new();
        if payload.len() + LITENETLIB_CHANNELED_HEADER_SIZE <= LITENETLIB_INITIAL_MTU {
            let mut packet = Vec::with_capacity(LITENETLIB_CHANNELED_HEADER_SIZE + payload.len());
            packet.push(PacketProperty::Channeled as u8 | (self.transport.connection_number << 5));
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
                .transport
                .fragment_id
                .fetch_add(1, Ordering::SeqCst)
                .wrapping_add(1);
            packets.reserve(total_fragments);
            for (part, chunk) in payload.chunks(RELIABLE_FRAGMENT_PAYLOAD_SIZE).enumerate() {
                let mut packet =
                    Vec::with_capacity(LITENETLIB_FRAGMENTED_HEADER_SIZE + chunk.len());
                packet.push(
                    PacketProperty::Channeled as u8
                        | (self.transport.connection_number << 5)
                        | 0x80,
                );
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
            let mut pending = self.transport.pending_reliable.lock().await;
            pending.extend(packets.iter().cloned());
            self.transport
                .pending_reliable_active
                .store(true, Ordering::Relaxed);
        }
        self.pump_reliable_window().await
    }

    pub(crate) async fn receive_loop(self: Arc<Self>) -> Result<()> {
        let mut buffer = vec![0u8; 65535];
        loop {
            if !self.transport.in_use.load(Ordering::Relaxed)
                || self.transport.shared_receive.load(Ordering::Relaxed)
            {
                break;
            }
            let len = tokio::select! {
                result = self.transport.socket.recv(&mut buffer) => result?,
                _ = self.transport.receive_shutdown.notified() => break,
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
        self.hooks.packet_diagnostics.record(self.index, reason);
    }

    #[inline]
    pub(crate) fn parse_received_packet<'a>(&self, bytes: &'a [u8]) -> Option<ParsedPacket<'a>> {
        parse_packet(bytes).or_else(|| {
            self.record_unparsed_packet(bytes);
            None
        })
    }

    /// The client ACKs a valid prefix even when a later entry is malformed.
    /// Stop at the first framing error or nested wrapper, without walking it.
    #[inline]
    pub(crate) fn merged_entries<'a>(
        &self,
        packet: ParsedPacket<'a>,
    ) -> impl Iterator<Item = CompactEntry<'a>> + use<'_, 'a> {
        let mut remaining = packet.payload;
        std::iter::from_fn(move || {
            if remaining.is_empty() {
                return None;
            }
            let entry = match packet.property {
                PacketProperty::CompactMerged => next_compact_entry(&mut remaining),
                PacketProperty::Merged => next_merged_entry(&mut remaining).and_then(|bytes| {
                    match PacketProperty::from_byte(*bytes.first()?) {
                        Some(PacketProperty::Merged | PacketProperty::CompactMerged) => None,
                        Some(PacketProperty::Unreliable)
                            if bytes.len() >= LITENETLIB_UNRELIABLE_HEADER_SIZE =>
                        {
                            Some(CompactEntry::Unreliable(
                                bytes[1],
                                &bytes[LITENETLIB_UNRELIABLE_HEADER_SIZE..],
                            ))
                        }
                        // Forward short or unknown inner headers to normal packet diagnostics.
                        _ => Some(CompactEntry::Raw(bytes)),
                    }
                }),
                _ => None,
            };
            if entry.is_none() {
                remaining = &[];
                self.hooks
                    .packet_diagnostics
                    .record(self.index, DropReason::InvalidMerged);
            }
            entry
        })
    }

    pub(crate) async fn handle_packet(&self, bytes: &[u8]) -> Result<()> {
        let Some(packet) = self.parse_received_packet(bytes) else {
            return Ok(());
        };
        let mut observation_time = None;
        match packet.property {
            PacketProperty::Merged | PacketProperty::CompactMerged => {
                self.note_received_packet(packet.property, &mut observation_time);
                for entry in self.merged_entries(packet) {
                    match entry {
                        CompactEntry::Unreliable(channel, payload) => {
                            self.handle_unreliable_entry(channel, payload, &mut observation_time)
                                .await;
                        }
                        CompactEntry::Raw(inner) => {
                            if let Some(frame) = self.parse_received_packet(inner) {
                                self.handle_raw_packet(inner, frame).await?;
                            }
                        }
                    }
                }
            }
            PacketProperty::Unreliable => {
                self.handle_unreliable_entry(bytes[1], packet.payload, &mut observation_time)
                    .await;
            }
            _ => self.handle_raw_packet(bytes, packet).await?,
        }
        Ok(())
    }

    async fn handle_raw_packet(&self, bytes: &[u8], packet: ParsedPacket<'_>) -> Result<()> {
        self.note_received_packet(packet.property, &mut None);
        match packet.property {
            PacketProperty::ConnectAccept
                if bytes.len() == 15
                    && i64::from_le_bytes(bytes[1..9].try_into().unwrap())
                        == self.transport.connect_time =>
            {
                let remote_peer = i32::from_le_bytes(bytes[11..15].try_into().unwrap());
                self.auth.accepted();
                *self.transport.remote_peer_id.lock().await = Some(remote_peer);
                if let Err(err) =
                    configure_load_sink_socket(&self.transport.socket, self.receive_policy())
                {
                    warn!(
                        "client {} failed to enable load-sink receive filter: {err}",
                        self.index
                    );
                }
                if !self.transport.connected.swap(true, Ordering::SeqCst) {
                    if let Some(session) = &self.hooks.image_benchmark {
                        session.note_connected(self.index);
                    }
                }
                self.refresh_shared_receive_eligibility();
                info!(
                    "client {} connected as remote peer {} with Basis protocol v{}",
                    self.index,
                    remote_peer,
                    self.auth.protocol_version.load(Ordering::Acquire)
                );
            }
            PacketProperty::ConnectAccept => {}
            PacketProperty::Disconnect
            | PacketProperty::PeerNotFound
            | PacketProperty::InvalidProtocol => {
                if packet.property == PacketProperty::Disconnect
                    && packet.connection_number == self.transport.connection_number
                    && bytes.get(1..9) == Some(self.transport.connect_time.to_le_bytes().as_slice())
                {
                    match self.auth.rejection(
                        packet.payload,
                        self.transport.connected.load(Ordering::Acquire),
                        self.transport.in_use.load(Ordering::Acquire),
                    ) {
                        LoginRejection::Duplicate => return Ok(()),
                        LoginRejection::Retry(retry) => {
                            warn!("client {}: server reports protocol v55; retrying legacy unencrypted login", self.index);
                            self.send_connected(&self.make_connect_request(&retry))
                                .await?;
                            return Ok(());
                        }
                        LoginRejection::Disconnect => {}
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
                if let Some(reply) = mtu_probe_reply(bytes, self.transport.connection_number) {
                    self.send_connected(&reply).await?;
                }
            }
            PacketProperty::Ack => {
                if let Some(ack) = self.bitmap_ack(bytes) {
                    self.process_ack(ack).await?;
                }
            }
            PacketProperty::Channeled => {
                if let Some(channel_id) = packet.channel_id {
                    self.handle_channeled_packet(
                        channel_id,
                        packet.sequence.unwrap_or(0),
                        packet.payload,
                        bytes[0] & 0x80 != 0,
                    )
                    .await?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Count the wrapper and each valid entry, reusing the timestamp for bulk traffic.
    #[inline]
    fn note_received_packet(
        &self,
        property: PacketProperty,
        observation_time: &mut Option<std::time::Instant>,
    ) {
        trace!("client {} received {:?}", self.index, property);
        if self.transport.connected.load(Ordering::Acquire)
            && self.transport.in_use.load(Ordering::Acquire)
        {
            if let Some(session) = &self.hooks.avatar_observer {
                let now = *observation_time.get_or_insert_with(std::time::Instant::now);
                session.note_packet((self.index, self.transport.connect_time), now);
            }
        }
    }

    /// Dispatch a borrowed payload without rebuilding a header for compact entries.
    #[inline]
    async fn handle_unreliable_entry(
        &self,
        channel: u8,
        payload: &[u8],
        observation_time: &mut Option<std::time::Instant>,
    ) {
        self.note_received_packet(PacketProperty::Unreliable, observation_time);
        if let Some(diagnostics) = &self.hooks.voice_diagnostics {
            diagnostics.receive_with_time(channel, payload, observation_time);
        }
        self.observe_avatar_channel_with_time(channel, payload, observation_time)
            .await;
    }

    #[cfg(test)]
    pub(crate) async fn observe_avatar_channel(&self, channel: u8, payload: &[u8]) {
        let mut observation_time = None;
        self.observe_avatar_channel_with_time(channel, payload, &mut observation_time)
            .await;
    }

    async fn observe_avatar_channel_with_time(
        &self,
        channel: u8,
        payload: &[u8],
        observation_time: &mut Option<std::time::Instant>,
    ) {
        let mut image_scene = false;
        if matches!(channel, channels::SCENE | channels::DIRECT_SCENE_SERVER) {
            let image_network_id = self.hooks.image_network_id.load(Ordering::Acquire);
            if let (Some(session), true) =
                (&self.hooks.image_benchmark, image_network_id != u16::MAX)
            {
                image_scene = payload.get(2..4) == Some(image_network_id.to_le_bytes().as_slice());
                session.observe(self.index, image_network_id, payload);
            }
        }
        if channel == channels::SCENE && !image_scene {
            if let Some(session) = &self.hooks.scene_session {
                session.observe(payload);
            }
        }
        let Some(session) = &self.hooks.avatar_observer else {
            return;
        };
        if !session.could_own(self.index) {
            return;
        }
        let observer_position = self.avatar.pose.lock().await.position();
        if let Some(mut state) = session.lock() {
            let now = *observation_time.get_or_insert_with(std::time::Instant::now);
            // Check after locking: a deactivated/replaced client must not reclaim ownership.
            if self.transport.connected.load(Ordering::Acquire)
                && self.transport.in_use.load(Ordering::Acquire)
                && session.claim(&mut state, (self.index, self.transport.connect_time), now)
            {
                state
                    .observer
                    .observe_channel(channel, payload, observer_position, now);
            }
        }
    }

    pub(crate) fn metadata_state(&self) -> std::sync::MutexGuard<'_, Option<ServerAvatarMetadata>> {
        match self.avatar.server_avatar_metadata.lock() {
            Ok(state) => state,
            Err(poisoned) => {
                let mut state = poisoned.into_inner();
                *state = None;
                self.avatar.server_avatar_metadata.clear_poison();
                self.transport
                    .shared_receive_eligible
                    .store(false, Ordering::Release);
                self.avatar
                    .force_avatar_keyframe
                    .store(true, Ordering::Release);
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
        match self.transport.received_reliable.lock() {
            Ok(state) => Some(state),
            Err(_) => {
                // Resetting an ACK/replay window could acknowledge lost data or replay auth.
                // Fail this connection closed; a replacement has fresh protocol state.
                if self.transport.in_use.load(Ordering::Acquire) {
                    warn!(
                        client = self.index,
                        "reliable receive mutex poisoned; deactivating connection without ACK"
                    );
                    self.deactivate();
                }
                self.transport.ack_pending.store(false, Ordering::Relaxed);
                None
            }
        }
    }

    /// The first client and all observer candidates need full fanout. The
    /// image receiver can share a socket worker unless it also tracks voice.
    pub(crate) fn receive_policy(&self) -> ReceivePolicy {
        let image = self.hooks.image_benchmark.is_some();
        let voice = self.hooks.voice_diagnostics.is_some();
        if self.index == 0 || self.hooks.avatar_observer.is_some() || (image && voice) {
            ReceivePolicy::Dedicated
        } else if image || self.hooks.disable_sink_filter {
            ReceivePolicy::SharedUnfiltered
        } else {
            ReceivePolicy::SharedFiltered {
                receive_voice: voice,
            }
        }
    }

    pub(crate) fn refresh_shared_receive_eligibility(&self) {
        let metadata_ready = self.metadata_state().is_some();
        if shared_receive_handoff_ready(
            self.transport.connected.load(Ordering::Acquire),
            metadata_ready,
        ) {
            self.transport
                .shared_receive_eligible
                .store(true, Ordering::Release);
        }
    }

    #[cfg(test)]
    pub(crate) async fn handle_channeled(
        &self,
        channel_id: u8,
        sequence: u16,
        payload: &[u8],
    ) -> Result<()> {
        self.handle_channeled_packet(channel_id, sequence, payload, false)
            .await
    }

    pub(crate) fn accept_channeled_sequence(
        &self,
        channel_id: u8,
        sequence: u16,
        fragmented: bool,
    ) -> bool {
        match DeliveryMethod::from_channel_id(channel_id) {
            DeliveryMethod::ReliableSequenced if fragmented => return false,
            DeliveryMethod::ReliableOrdered
            | DeliveryMethod::ReliableUnordered
            | DeliveryMethod::ReliableSequenced => {}
            _ => return true,
        }
        let Some(is_new) = self
            .reliable_receive_state()
            .map(|mut state| state.mark_reliable(channel_id, sequence))
        else {
            return false;
        };
        self.transport.ack_pending.store(true, Ordering::Relaxed);
        is_new
    }

    async fn handle_channeled_packet(
        &self,
        channel_id: u8,
        sequence: u16,
        packet_payload: &[u8],
        fragmented: bool,
    ) -> Result<()> {
        let channel = channel_id / 4;
        if !self.accept_channeled_sequence(channel_id, sequence, fragmented) {
            return Ok(());
        }

        let mut assembled = None;
        if fragmented {
            let fragment_result = self.transport.fragment_reassembler.lock().unwrap().push(
                channel_id,
                packet_payload,
                std::time::Instant::now(),
            );
            match fragment_result {
                FragmentResult::Complete(bytes) => assembled = Some(bytes),
                FragmentResult::Pending => return Ok(()),
                FragmentResult::Duplicate => {
                    if let Some(session) = &self.hooks.image_benchmark {
                        session.note_fragment_duplicate();
                    }
                    return Ok(());
                }
                FragmentResult::Invalid => {
                    warn!(client=self.index, channel_id, sequence, reason=?self.transport.fragment_reassembler.lock().unwrap().last_error(), header=?packet_payload.get(..LITENETLIB_FRAGMENT_HEADER_SIZE), "invalid reliable fragment assembly; deactivating connection");
                    if let Some(session) = &self.hooks.image_benchmark {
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

        // Count reliable voice only after its transport sequence has passed the
        // existing duplicate/window checks. Unreliable receive paths are counted
        // at their dispatch points because they have no transport deduplication.
        if let Some(diagnostics) = &self.hooks.voice_diagnostics {
            diagnostics.receive(channel, payload);
        }

        let mut image_scene = false;
        if matches!(channel, channels::SCENE | channels::DIRECT_SCENE_SERVER) {
            if let (Some(session), Some(network_id)) = (
                &self.hooks.image_benchmark,
                (self.hooks.image_network_id.load(Ordering::Acquire) != u16::MAX)
                    .then(|| self.hooks.image_network_id.load(Ordering::Relaxed)),
            ) {
                image_scene = payload.get(2..4) == Some(network_id.to_le_bytes().as_slice());
                session.observe(self.index, network_id, payload);
            }
        }
        if channel == channels::SCENE && !image_scene {
            if let Some(session) = &self.hooks.scene_session {
                session.observe(payload);
            }
        }
        if channel == channels::STORAGE {
            if let Some(session) = &self.hooks.persistence_session {
                session.observe(self, payload).await;
            }
        }
        match channel {
            channels::NET_ID_ASSIGN => {
                if let Ok(message) = ServerNetIdMessage::deserialize(&mut NetReader::new(payload)) {
                    self.observe_image_network_id(message);
                }
            }
            channels::NET_ID_ASSIGNS => {
                if let Ok(batch) = ServerUniqueIdMessages::deserialize(&mut NetReader::new(payload))
                {
                    for message in batch.messages {
                        self.observe_image_network_id(message);
                    }
                }
            }
            channels::AUTH_IDENTITY => {
                if let Some(response) = self.auth.challenge_response(payload)? {
                    self.send_reliable_ordered(channels::AUTH_IDENTITY, &response)
                        .await?;
                }
            }
            channels::META_DATA => match parse_server_avatar_metadata(payload) {
                Ok(metadata) => {
                    if self.hooks.avatar_observer.is_some() {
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
                self.avatar
                    .force_avatar_keyframe
                    .store(true, Ordering::Release);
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

    /// Flush one ACK per dirty channel: the absolute bitmap for ordered/unordered traffic,
    /// or just the latest sequence for reliable sequenced traffic. Snapshot under the lock
    /// so socket writes never block reception.
    pub(crate) async fn flush_acks(&self) -> Result<()> {
        let pending = {
            let Some(mut received) = self.reliable_receive_state() else {
                return Ok(());
            };
            received
                .take_dirty_channels()
                .into_iter()
                .filter_map(|channel_id| {
                    received.ack_for_channel(self.transport.connection_number, channel_id)
                })
                .collect::<Vec<_>>()
        };
        for packet in pending {
            self.send_connected(packet.as_bytes()).await?;
        }
        Ok(())
    }

    pub(crate) async fn send_pong(&self, sequence: u16) -> Result<()> {
        let pong = build_pong_packet(self.transport.connection_number, sequence);
        self.send_connected(&pong).await
    }

    pub(crate) async fn send_ping(&self) -> Result<()> {
        if !self.transport.connected.load(Ordering::Relaxed) {
            return Ok(());
        }
        let sequence = self.transport.ping_sequence.fetch_add(1, Ordering::SeqCst);
        let ping = build_ping_packet(self.transport.connection_number, sequence);
        self.send_connected(&ping).await
    }

    /// The client only sends ReliableOrdered messages. Header-only ACKs for
    /// ReliableSequenced traffic are valid but have no send queue to retire.
    #[inline]
    pub(crate) fn bitmap_ack<'a>(&self, bytes: &'a [u8]) -> Option<AckHeader<'a>> {
        match parse_ack_header(bytes) {
            Some(ack)
                if ack.connection_number == self.transport.connection_number
                    && !ack.bits.is_empty() =>
            {
                Some(ack)
            }
            None if bytes.len() != ACK_PACKET_SIZE => {
                self.hooks
                    .packet_diagnostics
                    .record(self.index, DropReason::InvalidAckSize);
                None
            }
            _ => None,
        }
    }

    async fn process_ack(&self, ack: AckHeader<'_>) -> Result<()> {
        let mut pending = self.transport.pending_reliable.lock().await;
        let Some(oldest) = pending
            .iter()
            .filter(|item| item.channel_id == ack.channel_id)
            .find_map(|item| item.sequence)
        else {
            drop(pending);
            return self.pump_reliable_window().await;
        };
        let Some(filter) = AckBitmapFilter::new(oldest, ack.window_start, ack.bits) else {
            return Ok(());
        };
        pending.retain(|item| {
            item.channel_id != ack.channel_id
                || !item.sequence.is_some_and(|seq| filter.acknowledges(seq))
        });
        self.transport
            .pending_reliable_active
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
            if !self.transport.in_use.load(Ordering::Relaxed) {
                break;
            }
            ticks = ticks.wrapping_add(1);

            // One ACK per channel whose window changed, however many packets arrived since.
            if self.transport.ack_pending.swap(false, Ordering::Relaxed) {
                let _ = self.flush_acks().await;
            }

            if ticks.is_multiple_of(RESEND_INTERVAL_TICKS)
                && self
                    .transport
                    .pending_reliable_active
                    .load(Ordering::Relaxed)
            {
                let _ = self.resend_reliable().await;
            }

            if ticks.is_multiple_of(PING_INTERVAL_TICKS) {
                let _ = self.send_ping().await;
            }
        }
    }

    pub(crate) async fn resend_reliable(&self) -> Result<()> {
        if !self.transport.connected.load(Ordering::Relaxed) {
            return Ok(());
        }

        // Reserve due packets while holding the queue lock, but never await a socket operation
        // while holding it. This lets an ACK remove packets while a resend batch is in flight.
        let now = SystemTime::now();
        let due = {
            let mut pending = self.transport.pending_reliable.lock().await;
            if pending.is_empty() {
                self.transport
                    .pending_reliable_active
                    .store(false, Ordering::Relaxed);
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
                let mut pending = self.transport.pending_reliable.lock().await;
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
    use basis_protocol::messages::{BasisSerialize, NetIdMessage, UshortUniqueIdMessage};

    #[tokio::test]
    async fn applies_network_id_assignments_only_after_decoding_the_whole_batch() {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = crate::tests::test_client(1, server.local_addr().unwrap()).await;
        let channel =
            DeliveryMethod::channel_id(channels::NET_ID_ASSIGNS, DeliveryMethod::ReliableOrdered);
        let messages = vec![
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
        ServerUniqueIdMessages { messages }
            .serialize(&mut writer)
            .unwrap();
        let payload = writer.as_slice();
        client
            .handle_channeled(channel, 0, &payload[..payload.len() - 1])
            .await
            .unwrap();
        assert_eq!(
            client.hooks.image_network_id.load(Ordering::Acquire),
            u16::MAX
        );
        client.handle_channeled(channel, 1, payload).await.unwrap();
        assert_eq!(client.hooks.image_network_id.load(Ordering::Acquire), 23);
    }
}
