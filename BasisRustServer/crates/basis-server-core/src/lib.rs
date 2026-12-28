mod admin;
mod avatar_ingest;
mod avatar_sync;
mod benchmark_validation;
mod content_share_validation;
mod departures;
mod dispatcher;
mod event_diagnostics;
mod gpu_distance;
mod health;
mod image_share;
mod message_registry;
use image_share::is_image_scene_upload;
#[cfg(test)]
mod image_tests;
pub mod memory_reclaim;
mod p2p;
mod peer_runtime;
mod protocol_dispatch;
mod rate_limit;
mod realtime;
mod relays;
mod rest_api;
mod scene_relay;
mod session_lifecycle;
mod statistics;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;
mod upload_budget;
#[cfg(test)]
mod week_sim;
#[cfg(test)]
mod wire_tests;

pub use avatar_sync::BsrProfilerSnapshot;
pub use message_registry::ServerMessageRegistry;
#[cfg(any(feature = "benchmark-validation", test))]
pub use scene_relay::SceneRelaySnapshot;
pub use statistics::{Statistics, StatisticsSnapshot};
#[cfg(any(feature = "benchmark-validation", test))]
pub use upload_budget::UploadBudgetSnapshot;

#[cfg(test)]
use admin::peer_by_uuid;
use admin::send_admin_text;
use anyhow::{Context, Result};
use avatar_ingest::ingest_avatar;
use basis_protocol::{
    application::NetworkApplication,
    avatar::BitQuality,
    avatar_delta::apply_delta_into,
    channels,
    did::{did_key_verifying_key, DidResponse},
    io::{NetReader, NetWriter},
    login::{connection_payload_hash, derive_uplink_key, did_login_transcript},
    messages::{
        decompress_permission_extras, AvatarDataMessage, BasisDeserialize, BasisMessageSubscribe,
        BasisSerialize, BytesMessage, CameraCountdownMessage, CameraShutterSoundMessage,
        ChatMessage, ClientBodyFitMessage, ClientCameraCountdownMessage,
        ClientCameraPipPositionMessage, ClientCameraPipStateMessage, ClientMetaDataMessage,
        ContentShareCleanupMessage, ContentShareMessage, ContentShareType, LocalLoadResource,
        ModifyResource, NetIdMessage, OwnershipTransferMessage, PreloadReadyMessage, ReadyMessage,
        RemoteAvatarDataMessage, RemoteSceneDataMessage, SceneDataMessage,
        ServerAudioSegmentMessage, ServerAvatarChangeMessage, ServerAvatarDataMessage,
        ServerBodyFitMessage, ServerChatMessage, ServerMetaDataMessage, ServerNetIdMessage,
        ServerReadyBatchMessage, ServerReadyMessage, ServerSceneDataMessage,
        ServerStatisticMessage, ServerUniqueIdMessages, SpawnPreloadedMessage, UnloadResource,
        UshortUniqueIdMessage, VoiceReceiversMessage,
    },
    server_info::ServerInfoResponse,
    version::SERVER_VERSION,
};
use basis_server_admin::ModerationLists;
pub use basis_server_config::{BasisUserRestrictionMode, ServerConfig};
use basis_server_permissions::PermissionManager;
use basis_server_resources::{
    ContentShareState, NetIdState, OwnershipState, PipState, ResourceState,
};
pub use basis_server_storage::admin::{StorageAdminAction, StorageAdminReply};
use basis_server_storage::{
    backend::{PlayerStorageBackend, StorageBackendContext, StorageBackendRegistry},
    PersistentDatabase,
};
use basis_transport::{
    DeliveryMethod, DisconnectReason, OrderedAdmissionConfig, OrderedEvent, PeerId, PeerSession,
    ServerEvent, TransportHandle,
};
use bytes::Bytes;
use dashmap::DashMap;
use dispatcher::{
    event_loop, handle_event, MAX_CRITICAL_ORDERED_EVENTS, MAX_LIFECYCLE_EVENTS,
    MAX_PENDING_ORDERED_EVENTS, MAX_PENDING_ORDERED_PER_LANE, MAX_PENDING_ORDERED_PER_PEER,
};
use parking_lot::{Mutex, RwLock};
use protocol_dispatch::handle_message;
use relays::{relay_scene_generic, relay_voice_message};
use session_lifecycle::{
    request_disconnect, JoinBroadcastState, PendingIdentity, MAX_PENDING_ADMISSIONS,
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs::{self, OpenOptions},
    io::Write,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;
use tokio::sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore};
use tracing::{error, info, warn};
use x25519_dalek::{EphemeralSecret, PublicKey};

pub use avatar_sync::{AvatarSyncConfig, AvatarSyncStats, AvatarSyncSystem, WORKERS_PER_SOCKET};

#[derive(Debug, Clone)]
pub struct ConnectedPeer {
    pub id: PeerId,
    pub metadata: ClientMetaDataMessage,
    pub ready: ReadyMessage,
    // Present for live connections. Unit fixtures that exercise app state without a
    // transport session may leave this absent.
    pub session: Option<PeerSession>,
    /// Whether this connection completed the connection-bound DID proof.
    pub identity_verified: bool,
    // A fresh counter per authenticated connection. Clones share admission work;
    // old in-flight permits cannot decrement a replacement connection's quota.
    pub(crate) scene_pending: Arc<AtomicU64>,
    pub(crate) upload_bucket: Arc<Mutex<upload_budget::Bucket>>,
    runtime: Arc<peer_runtime::PeerRuntime>,
}

#[derive(Default)]
struct ServerWorkers {
    leave_broadcast: Option<tokio::task::JoinHandle<()>>,
    background: Vec<tokio::task::JoinHandle<()>>,
}

/// A clone is a single reference to the running server. Only resources that
/// also outlive a borrow of the server (for example transport callbacks)
/// require an independent shared owner.
#[derive(Clone)]
pub struct ServerState(Arc<ServerStateInner>);

impl std::ops::Deref for ServerState {
    type Target = ServerStateInner;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

pub struct ServerStateInner {
    pub config: Arc<RwLock<ServerConfig>>,
    base_dir: PathBuf,
    config_path: PathBuf,
    pub transport: TransportHandle,
    pub authenticated_peers: Arc<DashMap<PeerId, ConnectedPeer>>,
    messages: ServerMessageRegistry,
    registry_supply: Bytes,
    join_broadcast: Mutex<JoinBroadcastState>,
    join_delivery: tokio::sync::Mutex<()>,
    pending_identity: Arc<DashMap<PeerId, PendingIdentity>>,
    admission_slots: Arc<Semaphore>,
    admission_commit: Mutex<()>,
    admissions_per_ip: Arc<Mutex<HashMap<IpAddr, usize>>>,
    pub permissions: PermissionManager,
    pub database: PersistentDatabase,
    pub player_storage: Option<Arc<dyn PlayerStorageBackend>>,
    pub resources: ResourceState,
    // Keep resource commits and their reliable messages in the same order.
    resource_operations: tokio::sync::Mutex<()>,
    pub net_ids: NetIdState,
    pub ownership: OwnershipState,
    pub content_share: ContentShareState,
    pub pip: PipState,
    #[cfg(test)]
    voice_recipients: DashMap<PeerId, Vec<PeerId>>,
    // Routing captures connection incarnations when recipients are configured.
    voice_recipient_sessions: Arc<DashMap<PeerId, Arc<Vec<PeerSession>>>>,
    upload_budget: Arc<upload_budget::UploadBudget>,
    scene_relay: Option<scene_relay::SceneRelay>,
    image_governor: image_share::ImageBandwidthGovernor<PeerSession>,
    image_cache: Mutex<image_share::ImageCache>,
    error_report_hashes: DashMap<String, HashSet<u64>>,
    pub avatar_sync: AvatarSyncSystem,
    memory_reclaim: Arc<std::sync::OnceLock<memory_reclaim::MemoryReclaimEpoch>>,
    pub p2p_broker: p2p::P2pBroker,
    pub moderation: ModerationLists,
    admin_runtime: admin::AdminRuntime,
    pub statistics: Statistics,
    pending_leaves: Mutex<Vec<PeerId>>,
    #[cfg(test)]
    retiring_peer_ids: DashMap<PeerId, ()>,
    shutdown: Arc<AtomicBool>,
    tick_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    workers: Mutex<ServerWorkers>,
    disconnect_tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    identity_timer_tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    shutdown_watch: watch::Sender<bool>,
    realtime: Arc<realtime::Workers>,
}

fn avatar_sync_config(config: &ServerConfig) -> AvatarSyncConfig {
    AvatarSyncConfig {
        max_degree_of_parallelism: config.bsrmax_degree_of_parallelism,
        send_phase_budget_percent: config.bsrsend_phase_budget_percent,
        default_interval_ms: config.bsrsmillisecond_default_interval.max(1) as u64,
        base_multiplier: config.bsrbase_multiplier as f32,
        increase_rate: config.bsrsincrease_rate,
        high_distance_sq: config.high_quality_distance * config.high_quality_distance,
        medium_distance_sq: config.medium_quality_distance * config.medium_quality_distance,
        low_distance_sq: config.low_quality_distance * config.low_quality_distance,
        enable_bundle_compression: config.enable_avatar_bundle_compression,
        enable_bundle_zstd: config.enable_avatar_bundle_zstd,
        bundle_zstd_delta_bundles: config.avatar_bundle_zstd_delta_bundles,
        bundle_zstd_level: config.avatar_bundle_zstd_level,
        enable_delta_compression: config.enable_avatar_delta_compression,
        delta_keyframe_interval_ms: config.avatar_delta_keyframe_interval_ms.max(1) as u64,
        delta_keyframe_max_interval_ms: config.avatar_delta_keyframe_max_interval_ms.max(0) as u64,
        strip_additional_data_at_low_quality: config.strip_additional_data_at_low_quality,
        bundle_min_messages: config.avatar_bundle_min_messages.max(1) as usize,
        bundle_min_bytes: config.avatar_bundle_min_bytes.max(0) as usize,
        min_receiver_slices: 1,
        max_receiver_slices: 32,
        tick_budget_ms: avatar_sync::DEFAULT_AVATAR_TICK_BUDGET_MS,
        receiver_cycle_budget_ms: avatar_sync::DEFAULT_AVATAR_RECEIVER_CYCLE_BUDGET_MS,
        receiver_flush_lanes: avatar_sync::DEFAULT_RECEIVER_FLUSH_LANES,
        sendmmsg: true,
        enable_compute_offload: config.enable_compute_offload,
        compute_device: config.compute_device.clone(),
        compute_distance_update_interval_ticks: config.compute_distance_update_interval_ticks.max(1)
            as u64,
        enable_bsr_profiling: config.enable_bsrprofiling || config.health_include_bsr_profiling,
        collect_extended_metrics: config.health_include_extended_metrics,
    }
    .apply_env_tuning()
}

impl ServerState {
    /// Persist the live configuration at the path supplied at startup and return that path.
    /// This performs blocking file I/O and must be called outside async runtime workers.
    pub fn save_config(&self) -> Result<&Path> {
        // Use the same exclusive upgrade slot as admin edits. A normal reader
        // could save the old snapshot after an edit wrote its replacement.
        self.config.upgradable_read().save(&self.config_path)?;
        Ok(&self.config_path)
    }

    pub async fn start(
        config: ServerConfig,
        base_dir: &Path,
    ) -> Result<(Self, oneshot::Sender<()>)> {
        Self::start_with_config_path(
            config,
            base_dir,
            &base_dir
                .join(ServerConfig::CONFIG_FOLDER_NAME)
                .join("config.xml"),
        )
        .await
    }

    /// Start with an explicit configuration file path and the built-in storage registry.
    pub async fn start_with_config_path(
        config: ServerConfig,
        base_dir: &Path,
        config_path: &Path,
    ) -> Result<(Self, oneshot::Sender<()>)> {
        Self::start_with_config_path_and_storage_registry(
            config,
            base_dir,
            config_path,
            StorageBackendRegistry::default(),
        )
        .await
    }

    /// Embedders can register custom storage backends before starting the server.
    /// The configured StorageBackend name is resolved against this registry.
    pub async fn start_with_storage_registry(
        config: ServerConfig,
        base_dir: &Path,
        registry: StorageBackendRegistry,
    ) -> Result<(Self, oneshot::Sender<()>)> {
        Self::start_with_config_path_and_storage_registry(
            config,
            base_dir,
            &base_dir
                .join(ServerConfig::CONFIG_FOLDER_NAME)
                .join("config.xml"),
            registry,
        )
        .await
    }

    /// Start with an explicit configuration file path and application-registered storage backends.
    ///
    /// The configured backend is initialized once at startup. Initialization
    /// failures stop startup so enabled storage is never silently unavailable.
    pub async fn start_with_config_path_and_storage_registry(
        config: ServerConfig,
        base_dir: &Path,
        config_path: &Path,
        registry: StorageBackendRegistry,
    ) -> Result<(Self, oneshot::Sender<()>)> {
        Self::start_with_registries(
            config,
            base_dir,
            config_path,
            registry,
            ServerMessageRegistry::default(),
        )
        .await
    }

    /// Bind application handlers and storage backends before accepting the first peer.
    /// The message table stays fixed for the lifetime of this server.
    pub async fn start_with_registries(
        config: ServerConfig,
        base_dir: &Path,
        config_path: &Path,
        registry: StorageBackendRegistry,
        messages: ServerMessageRegistry,
    ) -> Result<(Self, oneshot::Sender<()>)> {
        let (mut state, events) =
            Self::prepare(config, base_dir, config_path, registry, messages).await?;
        let transport = &state.transport;
        let lifecycle_events =
            transport.enable_lifecycle_event_queues(MAX_LIFECYCLE_EVENTS, MAX_LIFECYCLE_EVENTS)?;
        let (ordered_events, critical_events) =
            transport.enable_ordered_admission(OrderedAdmissionConfig {
                regular_capacity: MAX_PENDING_ORDERED_EVENTS,
                critical_capacity: MAX_CRITICAL_ORDERED_EVENTS,
                per_lane: MAX_PENDING_ORDERED_PER_LANE,
                per_peer: MAX_PENDING_ORDERED_PER_PEER,
                critical_per_lane: 2,
                critical_per_peer: 2,
                critical_channel: channels::AUTH_IDENTITY,
            })?;
        state.scene_relay = match scene_relay::SceneRelay::from_env(
            &state.transport,
            state.authenticated_peers.clone(),
        ) {
            Ok(relay) => relay,
            Err(error) => {
                Self(Arc::new(state)).shutdown().await?;
                return Err(error.context("starting scene relay"));
            }
        };
        let state = Self(Arc::new(state));
        let tick_thread = match state.avatar_sync.spawn_tick_loop(
            state.transport.clone(),
            state.shutdown.clone(),
            state.memory_reclaim.clone(),
            {
                let peers = state.authenticated_peers.clone();
                move || peers.iter().map(|entry| *entry.key()).collect()
            },
        ) {
            Ok(thread) => thread,
            Err(error) => {
                state.shutdown().await?;
                return Err(anyhow::Error::from(error).context("starting avatar tick thread"));
            }
        };
        *state.tick_thread.lock() = Some(tick_thread);
        if let Err(error) = realtime::start(&state) {
            state.shutdown().await?;
            return Err(error.context("starting realtime threads"));
        }
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let leave_broadcast = departures::spawn_leave_broadcast_loop(state.clone());
        let background = vec![
            image_share::spawn_image_replay_loop(state.clone()),
            spawn_content_expiry_loop(state.clone()),
            admin::spawn_permission_updates(state.clone()),
            tokio::spawn(event_loop(
                state.clone(),
                events,
                ordered_events,
                critical_events,
                lifecycle_events,
                shutdown_rx,
            )),
            spawn_database_snapshot_loop(state.database.clone(), state.shutdown_signal()),
            spawn_p2p_lifecycle_loop(state.clone()),
        ];
        *state.workers.lock() = ServerWorkers {
            leave_broadcast: Some(leave_broadcast),
            background,
        };
        let start_api = {
            let config = state.config.read();
            config.api_enabled && !config.api_key.is_empty()
        };
        if start_api {
            if let Err(error) = rest_api::start_rest_api_server(state.clone()).await {
                let _ = state.shutdown().await;
                return Err(error.context("starting REST management API"));
            }
        }
        Ok((state, shutdown_tx))
    }

    /// Bind once and initialize the shared services before assigning event
    /// receivers to workers. White-box tests can drive the same socket manually.
    async fn prepare(
        mut config: ServerConfig,
        base_dir: &Path,
        config_path: &Path,
        registry: StorageBackendRegistry,
        messages: ServerMessageRegistry,
    ) -> Result<(ServerStateInner, mpsc::Receiver<ServerEvent>)> {
        config.validate_startup()?;
        let registry_supply = messages.encode_supply()?;
        // RejoinOnly's captured population is session-only; a restart unlocks it.
        if config.basis_user_restriction_mode == BasisUserRestrictionMode::RejoinOnly {
            config.basis_user_restriction_mode = BasisUserRestrictionMode::Normal;
        }
        let permissions = PermissionManager::new(
            base_dir
                .join(ServerConfig::CONFIG_FOLDER_NAME)
                .join("permissions.xml"),
        );
        permissions.set_file_support(config.has_file_support);
        permissions.load_from_xml()?;
        permissions.ensure_defaults();
        permissions.save_to_xml()?;
        let _ = permissions.take_changes();
        let moderation = if config.has_file_support {
            ModerationLists::file_backed(base_dir.join(ServerConfig::CONFIG_FOLDER_NAME))?
        } else {
            ModerationLists::default()
        };
        let admin_runtime = admin::AdminRuntime::load(base_dir, &config)?;
        let database = if config.has_file_support {
            let database = PersistentDatabase::file_backed(
                base_dir
                    .join(ServerConfig::CONFIG_FOLDER_NAME)
                    .join("database.json"),
            );
            database.load()?;
            database
        } else {
            PersistentDatabase::default()
        };

        let player_storage = if config.storage_enabled {
            Some(
                registry
                    .create(
                        config.storage_backend.as_str(),
                        StorageBackendContext {
                            base_dir: base_dir.to_path_buf(),
                            config: config.clone(),
                        },
                    )
                    .await
                    .context("initializing configured player storage")?,
            )
        } else {
            None
        };

        let bind_addr = if config.override_auto_discovery_of_ipv {
            SocketAddr::new(
                config
                    .ipv4_address
                    .parse()
                    .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
                config.set_port,
            )
        } else if config.ipv6_enabled {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), config.set_port)
        } else {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), config.set_port)
        };
        let (transport, events) = TransportHandle::bind_with_config(
            bind_addr,
            &basis_transport::TransportConfig::from(&config),
        )
        .await?;
        transport.set_compact_merge_send(config.compact_merged);
        info!("server listening on {}", transport.local_addr()?);
        if !config.nat_punch_enabled {
            warn!(
                "[P2P] NatPunchEnabled=false; direct peer connections are disabled. Set NatPunchEnabled=true to enable them."
            );
        }

        let p2p_broker = p2p::P2pBroker::default();
        let mut avatar_sync = AvatarSyncSystem::new(avatar_sync_config(&config));
        avatar_sync.set_offloaded_pairs(p2p_broker.offloaded_pairs());

        let state = ServerStateInner {
            config: Arc::new(RwLock::new(config.clone())),
            base_dir: base_dir.to_path_buf(),
            config_path: config_path.to_path_buf(),
            transport,
            authenticated_peers: Arc::new(DashMap::new()),
            messages,
            registry_supply,
            join_broadcast: Mutex::new(JoinBroadcastState::default()),
            join_delivery: tokio::sync::Mutex::new(()),
            pending_identity: Arc::new(DashMap::new()),
            admission_slots: Arc::new(Semaphore::new(MAX_PENDING_ADMISSIONS)),
            admission_commit: Mutex::new(()),
            admissions_per_ip: Arc::new(Mutex::new(HashMap::new())),
            permissions,
            database,
            player_storage,
            resources: ResourceState::default(),
            net_ids: NetIdState::with_reserved_name(image_share::IMAGE_MANAGER_IDENTIFIER),
            ownership: OwnershipState::default(),
            content_share: ContentShareState::default(),
            pip: PipState::default(),
            #[cfg(test)]
            voice_recipients: DashMap::new(),
            voice_recipient_sessions: Arc::new(DashMap::new()),
            resource_operations: tokio::sync::Mutex::new(()),
            upload_budget: Arc::new(upload_budget::UploadBudget::new(
                config.max_upload_bytes_per_second_per_player,
            )),
            scene_relay: None,
            image_governor: image_share::ImageBandwidthGovernor::default(),
            image_cache: Mutex::new(image_share::ImageCache::default()),
            error_report_hashes: DashMap::new(),
            avatar_sync,
            memory_reclaim: Default::default(),
            p2p_broker,
            moderation,
            admin_runtime,
            statistics: Statistics::new(config.health_include_extended_metrics),
            pending_leaves: Mutex::new(Vec::new()),
            #[cfg(test)]
            retiring_peer_ids: DashMap::new(),
            shutdown: Arc::new(AtomicBool::new(false)),
            tick_thread: Mutex::new(None),
            workers: Mutex::default(),
            disconnect_tasks: Mutex::new(Vec::new()),
            identity_timer_tasks: Mutex::new(Vec::new()),
            shutdown_watch: watch::Sender::new(false),
            realtime: Arc::default(),
        };
        Ok((state, events))
    }

    #[cfg(test)]
    async fn manual_ingress(mut config: ServerConfig) -> (Self, mpsc::Receiver<ServerEvent>) {
        config.has_file_support = false;
        config.override_auto_discovery_of_ipv = true;
        config.ipv4_address = "127.0.0.1".into();
        config.set_port = 0;
        config.health_include_extended_metrics = true;
        let base_dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let (state, events) = Self::prepare(
            config,
            &base_dir,
            &base_dir.join("config.xml"),
            StorageBackendRegistry::default(),
            ServerMessageRegistry::default(),
        )
        .await
        .unwrap();
        (Self(Arc::new(state)), events)
    }

    /// Install the process allocator hook once. Each owner thread checks the
    /// epoch without taking a reader lock in the packet or tick loop.
    pub fn set_memory_reclaim_epoch(
        &self,
        epoch: memory_reclaim::MemoryReclaimEpoch,
    ) -> Result<()> {
        self.memory_reclaim
            .set(epoch)
            .map_err(|_| anyhow::anyhow!("memory reclaim hook is already installed"))
    }

    fn poll_memory_reclaim(&self) {
        if let Some(epoch) = self.memory_reclaim.get() {
            epoch.poll_current_thread();
        }
    }

    pub fn player_count(&self) -> usize {
        self.authenticated_peers.len()
    }

    /// Number of live connections configured for a sender. An absent entry
    /// means that no recipient list has been published for this sender yet.
    pub fn voice_recipient_count(&self, sender: PeerId) -> Option<usize> {
        self.voice_recipient_sessions
            .get(&sender)
            .map(|sessions| sessions.len())
    }

    /// Image relays refused and payload bytes avoided, including fan-out.
    pub fn image_egress_dropped(&self) -> (u64, u64) {
        self.image_governor.dropped()
    }

    /// Cached images, complete images, and retained payload/chunk-slot bytes.
    pub fn image_cache_stats(&self) -> (usize, usize, u64) {
        let cache = self.image_cache.lock();
        (cache.count(), cache.servable_count(), cache.total_bytes())
    }

    pub fn refresh_runtime_config(&self) {
        let config = self.config.read().clone();
        self.avatar_sync.update_config(avatar_sync_config(&config));
        self.transport.set_statistics_enabled(
            config.enable_statistics || config.health_include_extended_metrics,
        );
        self.transport
            .set_extended_statistics_enabled(config.health_include_extended_metrics);
        self.transport.set_compact_merge_send(config.compact_merged);
        self.statistics
            .set_enabled(config.health_include_extended_metrics);
        self.upload_budget.rate.store(
            config.max_upload_bytes_per_second_per_player,
            Ordering::Relaxed,
        );

        admin::refresh_rejoin_population(self);
    }

    pub async fn refresh_runtime_config_live(&self) {
        self.refresh_runtime_config();
        admin::broadcast_live_policy(self).await;
    }

    /// Console-only storage administration. No client protocol exposes these operations.
    pub async fn storage_admin(&self, action: StorageAdminAction) -> Result<StorageAdminReply> {
        self.player_storage
            .as_ref()
            .context("Player storage is off or unavailable")?
            .admin(action)
            .await
    }

    pub fn players_text(&self) -> String {
        let mut text = format!("Connected Player count is {} ", self.player_count());
        for peer in self.authenticated_peers.iter() {
            text.push_str(&format!(
                "Player: {} UUID: {}, ",
                peer.metadata.player_display_name, peer.metadata.player_uuid
            ));
        }
        text
    }

    pub fn status_text(&self) -> String {
        self.status_text_with_detail(false)
    }

    pub fn status_text_with_detail(&self, verbose: bool) -> String {
        let text = self.base_status_text_with_detail(verbose);
        #[cfg(any(feature = "benchmark-validation", test))]
        let text = {
            let mut text = text;
            let detailed = verbose && self.config.read().health_include_extended_metrics;
            if detailed {
                let upload = self.upload_budget_snapshot();
                text.push_str(&format!(
                "\nUploadBudget: rate={}B/s/peer burst={}s accepted={}/{}B rejected={}/{}B reliable-rejected={} oversized-reliable={} image-exempt={}/{}B",
                upload.bytes_per_second_per_player,
                upload.burst_seconds,
                upload.accepted_messages,
                upload.accepted_bytes,
                upload.rejected_messages,
                upload.rejected_bytes,
                upload.reliable_rejections,
                upload.oversized_reliable_messages,
                upload.image_exempt_messages,
                upload.image_exempt_bytes,
            ));
            }
            if let Some(snapshot) = self.scene_relay_snapshot().filter(|_| detailed) {
                text.push_str(&format!("\nSceneBatch: {snapshot:?}"));
            }
            text
        };
        text
    }

    fn base_status_text_with_detail(&self, verbose: bool) -> String {
        let players = self.player_count();
        if !self.config.read().health_include_extended_metrics {
            return if verbose {
                format!(
                    "Server is running and healthy\nPlayers: {players}\nExtended metrics: disabled (set HealthIncludeExtendedMetrics=true to collect them)"
                )
            } else {
                format!("Server is running and healthy. Players: {players}")
            };
        }

        let transport = self.transport.stats_snapshot();
        let avatar = self.avatar_sync.stats();
        let app = self.statistics.snapshot();
        if !verbose {
            return format!(
                "Server is running and healthy. Players: {} PendingReliable: {} QueuedReliable: {} AppIn: {} AppOut: {} RawIn: {} RawOut: {} AvatarIn: {} AvatarOut: {} ProtocolErrors: {} AvatarReceived: {} AvatarCoalesced: {} AvatarRejected: {} AvatarProcessed: {}",
                players,
                self.transport.pending_reliable_count(),
                self.transport.queued_reliable_count(),
                app.inbound_packets,
                app.outbound_packets,
                transport.raw_packets_received,
                transport.raw_packets_sent,
                avatar.inbound_updates,
                avatar.outbound_messages,
                app.protocol_errors,
                app.avatar_received,
                app.avatar_coalesced,
                app.avatar_rejected,
                app.avatar_processed,
            );
        }
        format!(
            "Server is running and healthy\nPlayers: {}\nReliable: pending={} queued={} window_fills={} retransmits={} dispatch_passes={} peers_visited={} acks_in={} acks_released={} acks_unknown_chan={} window_stalls={}\nApp messages: inbound={} outbound={} protocol_errors={}\nAvatar input: received={} coalesced={} rejected={} processed={}\nRaw UDP: packets_in={} packets_out={} bytes_in={} bytes_out={} would_block={}\nAvatar sync: inbound_updates={} outbound_messages={} outbound_logical_avatar_sends={} outbound_batches={} active_states={} pending_updates={} receiver_slices={} pending_replacements={} pending_buffered={}\nAvatar timing: ticks={} avg_tick_us={} smooth_tick_us={} avg_build_us={} avg_flush_us={} max_tick_us={} receiver_cycle_ms={} cycle_budget_ms={} tick_budget_ms={} tick_period_ms={}\nAvatar workers: send={}/{} pairs_per_worker_ms={:.0} send_duty={:.2} budget_percent={} process_cpu={:.1}% cores={}",
            players,
            self.transport.pending_reliable_count(),
            self.transport.queued_reliable_count(),
            transport.reliable_window_fills,
            transport.reliable_retransmits,
            transport.reliable_dispatch_passes,
            transport.reliable_peers_visited,
            transport.reliable_acks_received,
            transport.reliable_acks_released,
            transport.reliable_acks_unknown_channel,
            transport.reliable_window_stalls,
            app.inbound_packets,
            app.outbound_packets,
            app.protocol_errors,
            app.avatar_received,
            app.avatar_coalesced,
            app.avatar_rejected,
            app.avatar_processed,
            transport.raw_packets_received,
            transport.raw_packets_sent,
            transport.raw_bytes_received,
            transport.raw_bytes_sent,
            transport.raw_send_would_block,
            avatar.inbound_updates,
            avatar.outbound_messages,
            avatar.outbound_logical_avatar_sends,
            avatar.outbound_batches,
            avatar.active_states,
            avatar.pending_updates,
            avatar.slice_count,
            avatar.pending_replacements,
            avatar.pending_buffered,
            avatar.tick_count,
            avatar.avg_tick_micros,
            avatar.smoothed_tick_micros,
            avatar.avg_build_us(),
            avatar.avg_flush_us(),
            avatar.max_tick_micros,
            avatar.receiver_cycle_micros / 1000,
            avatar.receiver_cycle_budget_micros / 1000,
            avatar.tick_budget_micros / 1000,
            avatar.tick_period_ms,
            avatar.send.workers,
            avatar.send.cap,
            avatar.send.pairs_per_worker_ms,
            avatar.send.duty,
            avatar.send.budget_percent,
            avatar.send.cpu_fraction * 100.0,
            avatar.send.cores,
        )
    }

    fn shutdown_signal(&self) -> ShutdownSignal {
        ShutdownSignal(self.shutdown_watch.subscribe())
    }

    pub async fn shutdown(&self) -> Result<()> {
        if self.shutdown.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        // Retain the signal even when a worker has not subscribed yet.
        self.shutdown_watch.send_replace(true);
        self.transport.shutdown();
        self.realtime.wake_shutdown();
        // Save before waiting on any worker: native work or an in-flight handler
        // may never return. The console bounds this entire lifecycle, including
        // synchronous persistence and runtime teardown, with a watchdog.
        let initial_save = self.flush_shutdown_state();
        if let Err(err) = &initial_save {
            error!("initial shutdown persistence failed: {err:#}");
        }
        let ServerWorkers {
            leave_broadcast,
            background,
        } = std::mem::take(&mut *self.workers.lock());
        let mut worker_result = Ok(());
        for worker in leave_broadcast.into_iter().chain(background) {
            if let Err(err) = worker.await {
                warn!("server worker failed to join: {err}");
                worker_result = Err(anyhow::anyhow!("server worker failed to join: {err}"));
            }
        }
        // No ingress handler can still wait on scene capacity. Drain accepted
        // batches before retiring recipient sessions; joins run off the runtime.
        if let Some(relay) = &self.scene_relay {
            if let Err(error) = relay.drain().await {
                if worker_result.is_ok() {
                    worker_result = Err(error);
                }
            }
        }
        // Workers can no longer create identity timers. Dropping pending entries
        // cancels timers that have not started disconnecting; join every timer so
        // any cleanup it already claimed is visible before draining cleanup tasks.
        self.pending_identity.clear();
        let identity_timer_tasks = std::mem::take(&mut *self.identity_timer_tasks.lock());
        for task in identity_timer_tasks {
            if let Err(err) = task.await {
                warn!("identity timer failed to join: {err}");
                worker_result = Err(anyhow::anyhow!("identity timer failed to join: {err}"));
            }
        }
        // Retire every transport session, including accepted peers still waiting
        // for identity verification. No admission worker remains to add sessions.
        let sessions = self
            .transport
            .peer_snapshots()
            .into_iter()
            .filter_map(|peer| self.transport.peer_session(peer.id))
            .collect::<Vec<_>>();
        for session in sessions {
            let retired = match self
                .transport
                .disconnect_session(&session, "Server shutting down")
                .await
            {
                Ok(retired) => retired,
                Err(err) => {
                    // A disconnect error must not skip the remaining teardown or final save.
                    // Only Ok(true) grants ownership of the session cleanup.
                    error!("failed to retire session during shutdown: {err:#}");
                    if worker_result.is_ok() {
                        worker_result = Err(anyhow::anyhow!(
                            "disconnecting session during shutdown: {err:#}"
                        ));
                    }
                    false
                }
            };
            if retired {
                session.wait_for_read_leases().await;
                session_lifecycle::handle_disconnect(self, &session, DisconnectReason::Remote)
                    .await;
            }
        }
        let disconnect_tasks = std::mem::take(&mut *self.disconnect_tasks.lock());
        for task in disconnect_tasks {
            if let Err(err) = task.await {
                warn!("disconnect cleanup task failed to join: {err}");
                worker_result = Err(anyhow::anyhow!(
                    "disconnect cleanup task failed to join: {err}"
                ));
            }
        }
        // Accepted event handlers and all disconnect cleanup have now finished.
        self.image_governor.reset();
        self.image_cache.lock().reset();
        let final_save = self.flush_shutdown_state();
        if let Err(err) = &final_save {
            error!("final shutdown persistence failed: {err:#}");
        }
        let tick_thread = self.tick_thread.lock().take();
        let realtime_threads = self.realtime.take_threads();
        let realtime_result = tokio::task::spawn_blocking(move || {
            let mut failed = false;
            for thread in realtime_threads {
                failed |= thread.join().is_err();
            }
            if failed {
                Err(anyhow::anyhow!("realtime thread panicked"))
            } else {
                Ok(())
            }
        })
        .await
        .context("joining realtime threads")?;
        let tick_result = if let Some(thread) = tick_thread {
            tokio::task::spawn_blocking(move || thread.join())
                .await
                .context("joining avatar tick task")
                .and_then(|result| {
                    result.map_err(|_| anyhow::anyhow!("avatar tick thread panicked"))
                })
        } else {
            Ok(())
        };
        // Dropping the GPU channels stops new submissions; joining readback or
        // driver cleanup is deliberately still covered by the console watchdog.
        self.avatar_sync.stop_compute_offload().await;
        worker_result?;
        tick_result?;
        realtime_result?;
        final_save?;
        initial_save?;
        Ok(())
    }

    fn flush_shutdown_state(&self) -> Result<()> {
        let permissions = self.permissions.flush_pending_save();
        let database = self.database.shutdown();
        // Attempt both saves even if one fails.
        database?;
        permissions?;
        Ok(())
    }

    #[cfg(any(feature = "benchmark-validation", test))]
    pub fn upload_budget_snapshot(&self) -> UploadBudgetSnapshot {
        self.upload_budget.snapshot()
    }

    #[cfg(any(feature = "benchmark-validation", test))]
    pub fn scene_relay_snapshot(&self) -> Option<SceneRelaySnapshot> {
        self.scene_relay.as_ref().map(|relay| relay.snapshot())
    }

    pub async fn broadcast(
        &self,
        channel: u8,
        delivery: DeliveryMethod,
        payload: &[u8],
        except: Option<PeerId>,
    ) {
        for peer in self.authenticated_peers.iter() {
            let target = *peer.key();
            if Some(target) == except {
                continue;
            }
            if let Some(sender) = except {
                if !should_relay(channel, || self.p2p_broker.is_offloaded(sender, target)) {
                    continue;
                }
            }
            if self
                .transport
                .send(target, channel, delivery, payload)
                .await
                .is_ok()
            {
                self.statistics.record_outbound_packets(1);
            }
        }
    }
}

/// Async workers subscribe once. Only timer waits are interrupted, so a
/// shutdown still lets an in-progress persistence or maintenance pass finish.
struct ShutdownSignal(watch::Receiver<bool>);

impl ShutdownSignal {
    async fn wait(&mut self) {
        // wait_for checks the current value first, including for late subscribers.
        let _ = self.0.wait_for(|&stopping| stopping).await;
    }

    async fn wait_for_timer(&mut self, timer: impl std::future::Future) -> bool {
        tokio::select! {
            biased;
            _ = self.wait() => false,
            _ = timer => true,
        }
    }
}

const DATABASE_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(30);

fn spawn_database_snapshot_loop(
    database: PersistentDatabase,
    mut shutdown: ShutdownSignal,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut snapshots = tokio::time::interval_at(
            tokio::time::Instant::now() + DATABASE_SNAPSHOT_INTERVAL,
            DATABASE_SNAPSHOT_INTERVAL,
        );
        snapshots.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while shutdown.wait_for_timer(snapshots.tick()).await {
            let database = database.clone();
            match tokio::task::spawn_blocking(move || database.save_if_dirty()).await {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => error!("periodic world database snapshot failed: {error:#}"),
                Err(error) => error!("periodic world database snapshot task failed: {error}"),
            }
        }
    })
}

/// P2P carries spatial voice and generic avatar data. Announcements always
/// use the server broadcast, even between peers with an active direct link.
#[inline]
fn should_relay(channel: u8, is_offloaded: impl FnOnce() -> bool) -> bool {
    !matches!(
        channel,
        channels::VOICE | channels::VOICE_LARGE | channels::AVATAR
    ) || !is_offloaded()
}

fn spawn_p2p_lifecycle_loop(state: ServerState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut shutdown = state.shutdown_signal();
        while shutdown.wait_for_timer(interval.tick()).await {
            state
                .p2p_broker
                .maintain_lifecycle(&state.transport, tokio::time::Instant::now())
                .await;
        }
    })
}

fn content_locked(state: &ServerState, content_type: ContentShareType, peer: PeerId) -> bool {
    use basis_server_permissions::nodes;
    let (locked, bypass) = {
        let config = state.config.read();
        match content_type {
            ContentShareType::Avatar => (
                config.avatars_locked,
                Some(nodes::RESOURCE_LOCK_BYPASS_AVATAR),
            ),
            ContentShareType::Prop => (config.props_locked, Some(nodes::RESOURCE_LOCK_BYPASS_PROP)),
            ContentShareType::World => (
                config.worlds_locked,
                Some(nodes::RESOURCE_LOCK_BYPASS_WORLD),
            ),
            ContentShareType::Server => (
                config.servers_locked,
                Some(nodes::RESOURCE_LOCK_BYPASS_SERVER),
            ),
            ContentShareType::Link => (config.external_links_locked, None),
            ContentShareType::DollyTrack
            | ContentShareType::Text
            | ContentShareType::Folder
            | ContentShareType::Setting => (false, None),
        }
    };
    let Some(peer_state) = state.authenticated_peers.get(&peer) else {
        return true;
    };
    locked
        && !bypass.is_some_and(|node| {
            state
                .permissions
                .has(&peer_state.metadata.player_uuid, node)
        })
}

fn resource_locked(state: &ServerState, resource: &LocalLoadResource, peer: PeerId) -> bool {
    match resource.mode {
        0 => content_locked(state, ContentShareType::Prop, peer),
        1 => content_locked(state, ContentShareType::World, peer),
        _ => true,
    }
}

fn peer_has_permission(state: &ServerState, peer: PeerId, node: &str) -> bool {
    let Some(peer_state) = state.authenticated_peers.get(&peer) else {
        return false;
    };
    state
        .permissions
        .has(&peer_state.metadata.player_uuid, node)
}

fn has_protection_permission(state: &ServerState, peer: PeerId) -> bool {
    peer_has_permission(state, peer, basis_server_permissions::nodes::PROTECTION)
}

async fn broadcast_spawn_preloaded(state: &ServerState, spawn: SpawnPreloadedMessage) {
    let _resource_operation = state.resource_operations.lock().await;
    broadcast_spawn_preloaded_locked(state, spawn).await;
}

// The caller holds resource_operations through both the commit and sends.
async fn broadcast_spawn_preloaded_locked(state: &ServerState, spawn: SpawnPreloadedMessage) {
    if !state.resources.contains_resource(&spawn.loaded_net_id) {
        return;
    }
    for unload in state
        .resources
        .scene_unloads_except(Some(&spawn.loaded_net_id))
    {
        let mut writer = NetWriter::new();
        if let Err(err) = unload.serialize(&mut writer) {
            warn!("failed to serialize synchronized scene unload: {err}");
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
    let mut writer = NetWriter::new();
    if let Err(err) = spawn.serialize(&mut writer) {
        warn!("failed to serialize broadcast_spawn_preloaded: {err}");
        return;
    }
    state
        .broadcast(
            channels::SPAWN_PRELOADED,
            DeliveryMethod::ReliableOrdered,
            writer.as_slice(),
            None,
        )
        .await;
}

fn spawn_content_expiry_loop(state: ServerState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut shutdown = state.shutdown_signal();
        while shutdown.wait_for_timer(tick.tick()).await {
            for spawn in state.resources.timed_out_preloads() {
                broadcast_spawn_preloaded(&state, spawn).await;
            }
            let (leave, delete) = {
                let config = state.config.read();
                (
                    config.content_sphere_leave_timeout_seconds,
                    config.content_sphere_deletion_timer_seconds,
                )
            };
            for removed in state
                .content_share
                .expire_due(Instant::now(), leave, delete)
            {
                let mut writer = NetWriter::new();
                writer.put_u8(channels::CONTENT_SHARE_SUB_CLEANUP);
                if removed.serialize(&mut writer).is_err() {
                    continue;
                }
                state
                    .broadcast(
                        channels::CONTENT_SHARE,
                        DeliveryMethod::ReliableOrdered,
                        writer.as_slice(),
                        None,
                    )
                    .await;
            }
        }
    })
}

fn is_headless_platform(platform: &str) -> bool {
    matches!(
        platform.to_ascii_lowercase().as_str(),
        "headless" | "windowsserver" | "linuxserver" | "osxserver"
    )
}

pub fn migrate_legacy_resource_dirs(base_dir: &Path) -> Result<()> {
    let correct = base_dir.join(ServerConfig::INITIAL_RESOURCES_FOLDER_NAME);
    if correct.exists() {
        return Ok(());
    }
    for legacy in ["initalresources", "initialressources", "intialresources"] {
        let path = base_dir.join(legacy);
        if path.exists() {
            std::fs::rename(&path, &correct).with_context(|| {
                format!(
                    "migrating legacy resource directory {} to {}",
                    path.display(),
                    correct.display()
                )
            })?;
            break;
        }
    }
    Ok(())
}
