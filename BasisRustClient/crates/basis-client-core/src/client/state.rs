use super::OBSERVER_CANDIDATE_COUNT;
use crate::avatar::{PoseState, ServerAvatarMetadata};
use crate::config::Config;
use crate::diagnostics::ClientAvatarDiagnostics;
use crate::observer_session::ObserverSession;
use crate::packet_diagnostics::PacketDiagnostics;
use crate::transport::{ReliableFragmentReassembler, ReliableReceiveState, ReliableSend};
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU8};
use std::sync::{Arc, Mutex as StdMutex};
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, Notify};

#[derive(Debug)]
pub(crate) struct TransportState {
    pub(crate) socket: UdpSocket,
    pub(crate) server_addr: SocketAddr,
    pub(crate) connect_time: i64,
    pub(crate) connection_number: u8,
    pub(crate) local_peer_id: i32,
    pub(crate) remote_peer_id: Mutex<Option<i32>>,
    pub(crate) connected: AtomicBool,
    pub(crate) in_use: AtomicBool,
    pub(crate) intentional_reconnect: AtomicBool,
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
}

impl TransportState {
    pub(super) fn new(
        index: usize,
        socket: UdpSocket,
        server_addr: SocketAddr,
        connect_time: i64,
    ) -> Self {
        Self {
            socket,
            server_addr,
            connect_time,
            connection_number: 0,
            local_peer_id: index as i32,
            remote_peer_id: Mutex::new(None),
            connected: AtomicBool::new(false),
            in_use: AtomicBool::new(false),
            intentional_reconnect: AtomicBool::new(false),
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
        }
    }
}

#[derive(Debug)]
pub(crate) struct AvatarSimState {
    pub(crate) movement_sequence: AtomicU8,
    pub(crate) server_avatar_metadata: StdMutex<Option<ServerAvatarMetadata>>,
    pub(crate) force_avatar_keyframe: AtomicBool,
    pub(crate) pose: Mutex<PoseState>,
}

impl AvatarSimState {
    pub(super) fn new(spawn_base: [f32; 3]) -> Self {
        Self {
            movement_sequence: AtomicU8::new(0),
            server_avatar_metadata: StdMutex::new(None),
            force_avatar_keyframe: AtomicBool::new(false),
            pose: Mutex::new(PoseState::new_at(spawn_base)),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ClientHooks {
    pub(crate) avatar_observer: Option<Arc<ObserverSession>>,
    pub(crate) scene_session: Option<Arc<crate::scene::SceneSession>>,
    pub(crate) persistence_session: Option<Arc<crate::persistence::PersistenceSession>>,
    pub(crate) image_benchmark: Option<Arc<crate::image_benchmark::ImageBenchmarkSession>>,
    pub(crate) image_network_id: AtomicU16,
    pub(crate) packet_diagnostics: PacketDiagnostics,
    pub(crate) avatar_diagnostics: Option<Arc<ClientAvatarDiagnostics>>,
    pub(crate) voice_diagnostics: Option<crate::voice_diagnostics::VoiceDiagnostics>,
    pub(crate) disable_sink_filter: bool,
}

impl ClientHooks {
    pub(super) fn new(index: usize, config: &Config) -> Self {
        Self {
            avatar_observer: (index < OBSERVER_CANDIDATE_COUNT)
                .then(|| config.observer_session.clone())
                .flatten(),
            scene_session: (index == 0).then(|| config.scene_session.clone()).flatten(),
            persistence_session: config.persistence_session.clone(),
            image_benchmark: config
                .image_benchmark
                .as_ref()
                .filter(|session| index < session.client_count())
                .cloned(),
            image_network_id: AtomicU16::new(u16::MAX),
            packet_diagnostics: PacketDiagnostics::default(),
            avatar_diagnostics: config
                .client_settings
                .avatar_diagnostics
                .then(|| Arc::new(ClientAvatarDiagnostics::default())),
            voice_diagnostics: config.client_settings.voice_window.as_ref().map(|window| {
                crate::voice_diagnostics::VoiceDiagnostics::new(index, window.clone())
            }),
            disable_sink_filter: config.client_settings.disable_sink_filter,
        }
    }
}
