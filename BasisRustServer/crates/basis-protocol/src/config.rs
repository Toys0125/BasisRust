use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{env, fs, io::Write, path::Path};

#[cfg(windows)]
#[path = "windows_security.rs"]
mod windows_security;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[repr(u8)]
pub enum BasisUserRestrictionMode {
    #[default]
    #[serde(alias = "None")]
    Normal = 0,
    #[serde(alias = "BlackList", alias = "Blacklist")]
    BanList = 1,
    #[serde(alias = "WhiteList", alias = "Whitelist")]
    AllowList = 2,
    RejoinOnly = 3,
}

impl BasisUserRestrictionMode {
    #[allow(non_upper_case_globals)]
    pub const None: Self = Self::Normal;
    #[allow(non_upper_case_globals)]
    pub const WhiteList: Self = Self::AllowList;
    #[allow(non_upper_case_globals)]
    pub const BlackList: Self = Self::BanList;

    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "normal" | "none" | "0" => Some(Self::Normal),
            "banlist" | "blacklist" | "1" => Some(Self::BanList),
            "allowlist" | "whitelist" | "2" => Some(Self::AllowList),
            "rejoinonly" | "3" => Some(Self::RejoinOnly),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename = "Configuration", rename_all = "PascalCase", default)]
pub struct ServerConfig {
    pub config_version: i32,
    pub peer_limit: i32,
    pub network_stack_id: String,
    pub set_port: u16,
    pub port_mapping: bool,
    pub server_name: String,
    pub server_motd: String,
    /// Signed into the protocol-56 DID login transcript (BasisVR ServerUUID).
    pub server_uuid: String,
    pub company_name: String,
    pub product_name: String,
    pub use_native_sockets: bool,
    pub nat_punch_enabled: bool,
    pub ping_interval: i32,
    pub disconnect_timeout: i32,
    pub simulate_packet_loss: bool,
    pub simulate_latency: bool,
    pub simulation_packet_loss_chance: i32,
    pub simulation_min_latency: i32,
    pub simulation_max_latency: i32,
    pub reconnect_delay: i32,
    pub max_connect_attempts: i32,
    pub reuse_addresss: bool,
    pub dont_route: bool,
    pub enable_statistics: bool,
    pub ipv6_enabled: bool,
    pub mtu_override: i32,
    pub mtu_discovery: bool,
    /// Send-side CompactMerged toggle, matching BasisVR `LNLTransportConfig`.
    /// Defaults to true; when false the server packs qualifying batches as
    /// classic LiteNetLib Merged datagrams instead.
    pub compact_merged: bool,
    pub disconnect_on_unreachable: bool,
    pub allow_peer_address_change: bool,
    pub has_file_support: bool,
    pub health_check_host: String,
    pub health_check_port: u16,
    pub health_path: String,
    #[serde(
        rename = "HealthIncludeBSRProfiling",
        alias = "HealthIncludeBsrProfiling"
    )]
    pub health_include_bsr_profiling: bool,
    pub health_include_extended_metrics: bool,
    pub idle_memory_reclaim_enabled: bool,
    pub idle_memory_reclaim_settle_seconds: i32,
    pub idle_memory_reclaim_minimum_peak: i32,
    #[serde(
        rename = "BSRSMillisecondDefaultInterval",
        alias = "BsrsmillisecondDefaultInterval"
    )]
    pub bsrsmillisecond_default_interval: i32,
    #[serde(rename = "BSRBaseMultiplier", alias = "BsrbaseMultiplier")]
    pub bsrbase_multiplier: i32,
    #[serde(rename = "BSRSIncreaseRate", alias = "BsrsincreaseRate")]
    pub bsrsincrease_rate: f32,
    #[serde(rename = "BSRSlowestSendRate", alias = "BsrslowestSendRate")]
    pub bsrslowest_send_rate: f32,
    pub distance_update_interval_ticks: i32,
    pub enable_compute_offload: bool,
    pub compute_device: String,
    pub compute_distance_update_interval_ticks: i32,
    pub high_quality_distance: f32,
    pub medium_quality_distance: f32,
    pub low_quality_distance: f32,
    pub override_auto_discovery_of_ipv: bool,
    #[serde(rename = "IPv4Address", alias = "Ipv4Address")]
    pub ipv4_address: String,
    #[serde(rename = "IPv6Address", alias = "Ipv6Address")]
    pub ipv6_address: String,
    pub password: String,
    pub use_auth: bool,
    pub use_auth_identity: bool,
    pub basis_user_restriction_mode: BasisUserRestrictionMode,
    pub how_many_duplicate_auth_can_exist: i32,
    pub auth_validation_time_out_miliseconds: i32,
    pub max_pending_logins_per_address: i32,
    pub max_pending_logins: i32,
    pub enable_console: bool,
    pub disable_write_unless_admin_persistent_flag: bool,
    pub disable_read_unless_admin_persistent_flag: bool,
    pub enable_avatar_bundle_compression: bool,
    pub avatar_bundle_min_messages: i32,
    pub avatar_bundle_min_bytes: i32,
    pub enable_avatar_bundle_zstd: bool,
    pub avatar_bundle_zstd_delta_bundles: bool,
    pub avatar_bundle_zstd_level: i32,
    pub avatar_bundle_zstd_max_shed_tier: i32,
    pub enable_avatar_delta_compression: bool,
    pub avatar_delta_keyframe_interval_ms: i32,
    pub avatar_delta_keyframe_max_interval_ms: i32,
    pub strip_additional_data_at_low_quality: bool,
    pub enable_uplink_avatar_delta: bool,
    pub image_cache_enabled: bool,
    pub image_cache_max_megabytes: i32,
    pub image_cache_minimum_per_owner_megabytes: i32,
    pub image_share_egress_megabits_per_second: i32,
    pub image_share_download_megabits_per_second: i32,
    pub image_share_egress_enforcement_percent: i32,
    pub image_pickup_range_meters: f32,
    #[serde(rename = "EnableBSRProfiling", alias = "EnableBsrprofiling")]
    pub enable_bsrprofiling: bool,
    pub log_connection_handshake: bool,
    #[serde(
        rename = "BSRMaxDegreeOfParallelism",
        alias = "BsrmaxDegreeOfParallelism"
    )]
    pub bsrmax_degree_of_parallelism: i32,
    #[serde(
        rename = "BSRSendPhaseBudgetPercent",
        alias = "BsrsendPhaseBudgetPercent"
    )]
    pub bsrsend_phase_budget_percent: i32,
    #[serde(rename = "BSRMaxSliceCount", alias = "BsrmaxSliceCount")]
    pub bsrmax_slice_count: i32,
    pub voice_frame_duration_ms: i32,
    pub disallow_headless: bool,
    pub avatars_locked: bool,
    pub props_locked: bool,
    pub worlds_locked: bool,
    pub servers_locked: bool,
    pub third_person_disabled: bool,
    pub additional_avatar_data_lock: bool,
    pub camera_metadata_disallow_mask: u8,
    pub crash_reporting_enabled: bool,
    pub max_microphone_range_meters: f32,
    pub max_hearing_range_meters: f32,
    pub min_avatar_eye_height_meters: f32,
    pub max_avatar_eye_height_meters: f32,
    pub max_content_spheres_per_player: i32,
    pub content_sphere_leave_timeout_seconds: i32,
    pub content_sphere_deletion_timer_seconds: i32,
    pub max_network_ids_per_player: i32,
    pub max_loaded_resources_per_player: i32,
    /// Authenticated application-data uploads before fanout; 0 disables admission.
    /// Images retain their separate client-advertised allowance. Transport/control bytes are excluded.
    pub max_upload_bytes_per_second_per_player: u64,
    pub max_scene_relay_megabits_per_second_per_player: i32,
    pub playspace_mover_locked: bool,
    pub direct_connect_locked: bool,
    pub cilbox_locked: bool,
    pub images_locked: bool,
    pub gifs_locked: bool,
    pub locomotion_policy_fields: u8,
    pub locomotion_policy_jump_height: f32,
    pub locomotion_policy_walk_speed: f32,
    pub locomotion_policy_run_speed: f32,
    pub locomotion_policy_gravity: f32,
    pub locomotion_policy_mode: u8,
    #[serde(rename = "EndEffectorIKDisabled", alias = "EndEffectorIkDisabled")]
    pub end_effector_ik_disabled: bool,
    pub text_chat_locked: bool,
    pub voice_chat_locked: bool,
    pub media_player_locked: bool,
    pub camera_capture_locked: bool,
    pub prop_grabbing_locked: bool,
    pub safe_display_names_forced: bool,
    pub content_removal_locked: bool,
    pub external_links_locked: bool,
    pub avatar_hosting_locked: bool,
    pub video_clips_locked: bool,
    pub keep_shared_media_on_leave: bool,
    pub avatar_share_requests_locked: bool,
    pub image_max_resolution_k: u8,
    pub video_clip_max_megabytes: u16,
    pub video_clip_max_per_player: u8,
    pub video_clip_cache_enabled: bool,
    pub video_clip_cache_max_megabytes: i32,
    pub video_clip_cache_serve_megabytes_per_second: i32,
    pub video_clip_cache_directory: String,
    pub screen_share_locked: bool,
    pub screen_share_max_concurrent: i32,
    pub screen_share_max_kilobits_per_second: i32,
    pub screen_share_egress_megabits_per_second: i32,
    pub avatar_host_max_megabytes: i32,
    pub avatar_host_cache_megabytes: i32,
    pub storage_enabled: bool,
    pub storage_backend: String,
    pub storage_max_bytes_per_player: i32,
    pub storage_max_total_megabytes: i32,
    pub storage_connection_string: String,
    pub storage_sql_table: String,
    pub api_enabled: bool,
    pub api_host: String,
    pub api_port: u16,
    pub api_key: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            config_version: Self::CURRENT_CONFIG_VERSION,
            peer_limit: u16::MAX as i32,
            network_stack_id: String::new(),
            set_port: 4296,
            port_mapping: true,
            server_name: "Basis Server".to_string(),
            server_motd: String::new(),
            server_uuid: String::new(),
            company_name: crate::application::DEFAULT_COMPANY_NAME.to_string(),
            product_name: crate::application::DEFAULT_PRODUCT_NAME.to_string(),
            use_native_sockets: true,
            nat_punch_enabled: true,
            ping_interval: 1500,
            disconnect_timeout: 30000,
            simulate_packet_loss: false,
            simulate_latency: false,
            simulation_packet_loss_chance: 10,
            simulation_min_latency: 50,
            simulation_max_latency: 150,
            reconnect_delay: 500,
            max_connect_attempts: 10,
            reuse_addresss: false,
            dont_route: false,
            enable_statistics: true,
            ipv6_enabled: true,
            mtu_override: 0,
            mtu_discovery: true,
            compact_merged: true,
            disconnect_on_unreachable: false,
            allow_peer_address_change: true,
            has_file_support: true,
            health_check_host: "localhost".to_string(),
            health_check_port: 10666,
            health_path: "/health".to_string(),
            health_include_bsr_profiling: false,
            health_include_extended_metrics: false,
            idle_memory_reclaim_enabled: true,
            idle_memory_reclaim_settle_seconds: 30,
            idle_memory_reclaim_minimum_peak: 8,
            bsrsmillisecond_default_interval: 50,
            bsrbase_multiplier: 1,
            bsrsincrease_rate: 0.005,
            bsrslowest_send_rate: 2.55,
            distance_update_interval_ticks: 125,
            enable_compute_offload: false,
            compute_device: String::new(),
            compute_distance_update_interval_ticks: 32,
            high_quality_distance: 10.0,
            medium_quality_distance: 20.0,
            low_quality_distance: 40.0,
            override_auto_discovery_of_ipv: false,
            ipv4_address: "0.0.0.0".to_string(),
            ipv6_address: "::1".to_string(),
            // Never create a server that silently accepts the published
            // compatibility credential. Operators must configure a secret or
            // explicitly disable authentication for a public server.
            password: String::new(),
            use_auth: true,
            use_auth_identity: true,
            basis_user_restriction_mode: BasisUserRestrictionMode::None,
            how_many_duplicate_auth_can_exist: 2,
            auth_validation_time_out_miliseconds: 9000,
            max_pending_logins_per_address: 32,
            max_pending_logins: 4096,
            enable_console: true,
            disable_write_unless_admin_persistent_flag: true,
            disable_read_unless_admin_persistent_flag: false,
            enable_avatar_bundle_compression: true,
            avatar_bundle_min_messages: 2,
            avatar_bundle_min_bytes: 128,
            enable_avatar_bundle_zstd: true,
            avatar_bundle_zstd_delta_bundles: false,
            avatar_bundle_zstd_level: -5,
            avatar_bundle_zstd_max_shed_tier: 1,
            enable_avatar_delta_compression: true,
            avatar_delta_keyframe_interval_ms: 500,
            avatar_delta_keyframe_max_interval_ms: 2000,
            strip_additional_data_at_low_quality: true,
            enable_uplink_avatar_delta: true,
            image_cache_enabled: true,
            image_cache_max_megabytes: 512,
            image_cache_minimum_per_owner_megabytes: 32,
            image_share_egress_megabits_per_second: 200,
            image_share_download_megabits_per_second: 200,
            image_share_egress_enforcement_percent: 150,
            image_pickup_range_meters: 64.0,
            enable_bsrprofiling: false,
            log_connection_handshake: false,
            bsrmax_degree_of_parallelism: 0,
            bsrsend_phase_budget_percent: 0,
            bsrmax_slice_count: 0,
            voice_frame_duration_ms: 20,
            disallow_headless: false,
            avatars_locked: false,
            props_locked: false,
            worlds_locked: true,
            servers_locked: false,
            third_person_disabled: false,
            additional_avatar_data_lock: false,
            camera_metadata_disallow_mask: 0,
            crash_reporting_enabled: true,
            max_microphone_range_meters: 25.0,
            max_hearing_range_meters: 25.0,
            min_avatar_eye_height_meters: 0.1,
            max_avatar_eye_height_meters: 100.0,
            max_content_spheres_per_player: 32,
            content_sphere_leave_timeout_seconds: 60,
            content_sphere_deletion_timer_seconds: 0,
            max_network_ids_per_player: 32768,
            max_loaded_resources_per_player: 16384,
            max_upload_bytes_per_second_per_player: 128 * 1024,
            max_scene_relay_megabits_per_second_per_player: 0,
            playspace_mover_locked: false,
            direct_connect_locked: false,
            cilbox_locked: false,
            images_locked: false,
            gifs_locked: false,
            locomotion_policy_fields: 0,
            locomotion_policy_jump_height: 1.0,
            locomotion_policy_walk_speed: 2.5,
            locomotion_policy_run_speed: 4.0,
            locomotion_policy_gravity: -9.81,
            locomotion_policy_mode: 0,
            end_effector_ik_disabled: false,
            text_chat_locked: false,
            voice_chat_locked: false,
            media_player_locked: false,
            camera_capture_locked: false,
            prop_grabbing_locked: false,
            safe_display_names_forced: false,
            content_removal_locked: false,
            external_links_locked: false,
            avatar_hosting_locked: false,
            video_clips_locked: false,
            keep_shared_media_on_leave: false,
            avatar_share_requests_locked: false,
            image_max_resolution_k: 4,
            video_clip_max_megabytes: 96,
            video_clip_max_per_player: 3,
            video_clip_cache_enabled: true,
            video_clip_cache_max_megabytes: 1024,
            video_clip_cache_serve_megabytes_per_second: 64,
            video_clip_cache_directory: String::new(),
            screen_share_locked: false,
            screen_share_max_concurrent: 8,
            screen_share_max_kilobits_per_second: 12000,
            screen_share_egress_megabits_per_second: 200,
            avatar_host_max_megabytes: 256,
            avatar_host_cache_megabytes: 1024,
            storage_enabled: true,
            storage_backend: "file".to_owned(),
            storage_max_bytes_per_player: 16_384,
            storage_max_total_megabytes: 256,
            storage_connection_string: String::new(),
            storage_sql_table: "basis_storage".to_owned(),
            api_enabled: false,
            api_host: "localhost".to_string(),
            api_port: 10667,
            api_key: String::new(),
        }
    }
}

impl ServerConfig {
    pub const CURRENT_CONFIG_VERSION: i32 = 20;
    pub const CONFIG_FOLDER_NAME: &'static str = "config";
    pub const LOGS_FOLDER_NAME: &'static str = "logs";
    pub const INITIAL_RESOURCES_FOLDER_NAME: &'static str = "initialresources";
    pub const DEFAULT_LIBRARY_FOLDER_NAME: &'static str = "defaultlibrary";

    /// Reject unsafe authentication settings at startup and during live edits.
    pub fn validate_auth(&self) -> Result<()> {
        if self.use_auth && self.password.trim().is_empty() {
            anyhow::bail!("authentication is enabled but Password is empty; set a non-empty Password or explicitly set UseAuth=false for a public server");
        }
        Ok(())
    }

    /// Validate settings that must be supported before startup can proceed.
    pub fn validate_startup(&self) -> Result<()> {
        self.validate_auth()?;
        anyhow::ensure!(
            !self.api_enabled,
            "ApiEnabled=true is not supported: this server build does not provide the API service; set ApiEnabled=false"
        );
        Ok(())
    }

    pub fn load_or_create(path: &Path) -> Result<Self> {
        if path.exists() {
            let text = fs::read_to_string(path)
                .with_context(|| format!("reading config {}", path.display()))?;
            let mut config = quick_xml::de::from_str::<Self>(&text)
                .with_context(|| format!("parsing config {}", path.display()))?;
            let needs_extended_metrics_field = !text.contains("<HealthIncludeExtendedMetrics>");
            if config.config_version != Self::CURRENT_CONFIG_VERSION || needs_extended_metrics_field
            {
                config.config_version = Self::CURRENT_CONFIG_VERSION;
                config.save(path)?;
            }
            return Ok(config);
        }

        let config = Self::default();
        config.save(path)?;
        Ok(config)
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("creating config directory {}", parent.display()))?;
        }
        let mut xml = String::new();
        let mut serializer = quick_xml::se::Serializer::new(&mut xml);
        serializer.indent(' ', 2);
        self.serialize(serializer)?;
        xml.push('\n');

        atomic_write(path, xml.as_bytes())
    }

    pub fn process_environment_overrides(&mut self) -> Result<()> {
        self.process_environment_overrides_with(|name| env::var(name))
    }

    fn process_environment_overrides_with(
        &mut self,
        read_env: impl Fn(&str) -> std::result::Result<String, env::VarError>,
    ) -> Result<()> {
        macro_rules! override_field {
            ($env_name:literal, $field:ident, $ty:ty) => {
                if let Ok(value) = read_env($env_name) {
                    if let Ok(parsed) = value.parse::<$ty>() {
                        self.$field = parsed;
                    }
                }
            };
        }
        macro_rules! override_string {
            ($env_name:literal, $field:ident) => {
                if let Ok(value) = read_env($env_name) {
                    self.$field = value;
                }
            };
        }

        override_field!("ConfigVersion", config_version, i32);
        override_field!("PeerLimit", peer_limit, i32);
        override_string!("NetworkStackId", network_stack_id);
        override_field!("SetPort", set_port, u16);
        override_field!("PortMapping", port_mapping, bool);
        override_field!(
            "MaxPendingLoginsPerAddress",
            max_pending_logins_per_address,
            i32
        );
        override_field!("MaxPendingLogins", max_pending_logins, i32);
        override_string!("ServerName", server_name);
        override_string!("ServerMotd", server_motd);
        override_string!("CompanyName", company_name);
        override_string!("ProductName", product_name);
        override_field!("UseNativeSockets", use_native_sockets, bool);
        override_field!("NatPunchEnabled", nat_punch_enabled, bool);
        override_field!("PingInterval", ping_interval, i32);
        override_field!("DisconnectTimeout", disconnect_timeout, i32);
        override_field!("SimulatePacketLoss", simulate_packet_loss, bool);
        override_field!("SimulateLatency", simulate_latency, bool);
        override_field!(
            "SimulationPacketLossChance",
            simulation_packet_loss_chance,
            i32
        );
        override_field!("SimulationMinLatency", simulation_min_latency, i32);
        override_field!("SimulationMaxLatency", simulation_max_latency, i32);
        override_field!("ReconnectDelay", reconnect_delay, i32);
        override_field!("MaxConnectAttempts", max_connect_attempts, i32);
        override_field!("ReuseAddresss", reuse_addresss, bool);
        override_field!("DontRoute", dont_route, bool);
        override_field!("EnableStatistics", enable_statistics, bool);
        override_field!("IPv6Enabled", ipv6_enabled, bool);
        override_field!("MtuOverride", mtu_override, i32);
        override_field!("MtuDiscovery", mtu_discovery, bool);
        override_field!("CompactMerged", compact_merged, bool);
        override_field!("DisconnectOnUnreachable", disconnect_on_unreachable, bool);
        override_field!("AllowPeerAddressChange", allow_peer_address_change, bool);
        override_field!("HasFileSupport", has_file_support, bool);
        override_string!("HealthCheckHost", health_check_host);
        override_field!("HealthCheckPort", health_check_port, u16);
        override_string!("HealthPath", health_path);
        override_field!(
            "BSRSMillisecondDefaultInterval",
            bsrsmillisecond_default_interval,
            i32
        );
        override_field!("BSRBaseMultiplier", bsrbase_multiplier, i32);
        override_field!("BSRSIncreaseRate", bsrsincrease_rate, f32);
        override_field!("BSRSlowestSendRate", bsrslowest_send_rate, f32);
        override_field!("HighQualityDistance", high_quality_distance, f32);
        override_field!("MediumQualityDistance", medium_quality_distance, f32);
        override_field!("LowQualityDistance", low_quality_distance, f32);
        override_field!(
            "OverrideAutoDiscoveryOfIpv",
            override_auto_discovery_of_ipv,
            bool
        );
        override_string!("IPv4Address", ipv4_address);
        override_string!("IPv6Address", ipv6_address);
        override_field!("UseAuth", use_auth, bool);
        override_field!("UseAuthIdentity", use_auth_identity, bool);
        override_field!(
            "HowManyDuplicateAuthCanExist",
            how_many_duplicate_auth_can_exist,
            i32
        );
        override_field!(
            "AuthValidationTimeOutMiliseconds",
            auth_validation_time_out_miliseconds,
            i32
        );
        override_field!("EnableConsole", enable_console, bool);
        override_field!(
            "DisableWriteUnlessAdminPersistentFlag",
            disable_write_unless_admin_persistent_flag,
            bool
        );
        override_field!(
            "DisableReadUnlessAdminPersistentFlag",
            disable_read_unless_admin_persistent_flag,
            bool
        );
        override_field!(
            "EnableAvatarBundleCompression",
            enable_avatar_bundle_compression,
            bool
        );
        override_field!("AvatarBundleMinMessages", avatar_bundle_min_messages, i32);
        override_field!("AvatarBundleMinBytes", avatar_bundle_min_bytes, i32);
        override_field!("EnableBSRProfiling", enable_bsrprofiling, bool);
        override_field!("DisallowHeadless", disallow_headless, bool);
        override_field!("AvatarsLocked", avatars_locked, bool);
        override_field!("PropsLocked", props_locked, bool);
        override_field!("WorldsLocked", worlds_locked, bool);
        override_field!("ServersLocked", servers_locked, bool);
        override_field!("ThirdPersonDisabled", third_person_disabled, bool);
        override_field!(
            "AdditionalAvatarDataLock",
            additional_avatar_data_lock,
            bool
        );
        override_field!(
            "HealthIncludeBSRProfiling",
            health_include_bsr_profiling,
            bool
        );
        override_field!(
            "HealthIncludeExtendedMetrics",
            health_include_extended_metrics,
            bool
        );
        override_field!(
            "IdleMemoryReclaimEnabled",
            idle_memory_reclaim_enabled,
            bool
        );
        override_field!(
            "IdleMemoryReclaimSettleSeconds",
            idle_memory_reclaim_settle_seconds,
            i32
        );
        override_field!(
            "IdleMemoryReclaimMinimumPeak",
            idle_memory_reclaim_minimum_peak,
            i32
        );
        override_field!(
            "DistanceUpdateIntervalTicks",
            distance_update_interval_ticks,
            i32
        );
        override_field!("EnableComputeOffload", enable_compute_offload, bool);
        override_string!("ComputeDevice", compute_device);
        override_field!(
            "ComputeDistanceUpdateIntervalTicks",
            compute_distance_update_interval_ticks,
            i32
        );
        override_field!("EnableAvatarBundleZstd", enable_avatar_bundle_zstd, bool);
        override_field!(
            "AvatarBundleZstdDeltaBundles",
            avatar_bundle_zstd_delta_bundles,
            bool
        );
        override_field!("AvatarBundleZstdLevel", avatar_bundle_zstd_level, i32);
        override_field!(
            "AvatarBundleZstdMaxShedTier",
            avatar_bundle_zstd_max_shed_tier,
            i32
        );
        override_field!(
            "EnableAvatarDeltaCompression",
            enable_avatar_delta_compression,
            bool
        );
        override_field!(
            "AvatarDeltaKeyframeIntervalMs",
            avatar_delta_keyframe_interval_ms,
            i32
        );
        override_field!(
            "AvatarDeltaKeyframeMaxIntervalMs",
            avatar_delta_keyframe_max_interval_ms,
            i32
        );
        override_field!(
            "StripAdditionalDataAtLowQuality",
            strip_additional_data_at_low_quality,
            bool
        );
        override_field!("EnableUplinkAvatarDelta", enable_uplink_avatar_delta, bool);
        override_field!("ImageCacheEnabled", image_cache_enabled, bool);
        override_field!("ImageCacheMaxMegabytes", image_cache_max_megabytes, i32);
        override_field!(
            "ImageCacheMinimumPerOwnerMegabytes",
            image_cache_minimum_per_owner_megabytes,
            i32
        );
        override_field!(
            "ImageShareEgressMegabitsPerSecond",
            image_share_egress_megabits_per_second,
            i32
        );
        override_field!(
            "ImageShareDownloadMegabitsPerSecond",
            image_share_download_megabits_per_second,
            i32
        );
        override_field!(
            "ImageShareEgressEnforcementPercent",
            image_share_egress_enforcement_percent,
            i32
        );
        override_field!("ImagePickupRangeMeters", image_pickup_range_meters, f32);
        override_field!("LogConnectionHandshake", log_connection_handshake, bool);
        override_field!(
            "BSRMaxDegreeOfParallelism",
            bsrmax_degree_of_parallelism,
            i32
        );
        override_field!(
            "BSRSendPhaseBudgetPercent",
            bsrsend_phase_budget_percent,
            i32
        );
        override_field!("BSRMaxSliceCount", bsrmax_slice_count, i32);
        override_field!("VoiceFrameDurationMs", voice_frame_duration_ms, i32);
        override_field!(
            "CameraMetadataDisallowMask",
            camera_metadata_disallow_mask,
            u8
        );
        override_field!("CrashReportingEnabled", crash_reporting_enabled, bool);
        override_field!("MaxMicrophoneRangeMeters", max_microphone_range_meters, f32);
        override_field!("MaxHearingRangeMeters", max_hearing_range_meters, f32);
        override_field!(
            "MinAvatarEyeHeightMeters",
            min_avatar_eye_height_meters,
            f32
        );
        override_field!(
            "MaxAvatarEyeHeightMeters",
            max_avatar_eye_height_meters,
            f32
        );
        override_field!(
            "MaxContentSpheresPerPlayer",
            max_content_spheres_per_player,
            i32
        );
        override_field!("MaxNetworkIdsPerPlayer", max_network_ids_per_player, i32);
        override_field!(
            "MaxLoadedResourcesPerPlayer",
            max_loaded_resources_per_player,
            i32
        );
        override_field!(
            "MaxUploadBytesPerSecondPerPlayer",
            max_upload_bytes_per_second_per_player,
            u64
        );
        override_field!(
            "MaxSceneRelayMegabitsPerSecondPerPlayer",
            max_scene_relay_megabits_per_second_per_player,
            i32
        );
        override_field!("PlayspaceMoverLocked", playspace_mover_locked, bool);
        override_field!("DirectConnectLocked", direct_connect_locked, bool);
        override_field!("CilboxLocked", cilbox_locked, bool);
        override_field!("ImagesLocked", images_locked, bool);
        override_field!("GifsLocked", gifs_locked, bool);
        override_field!("LocomotionPolicyFields", locomotion_policy_fields, u8);
        override_field!(
            "LocomotionPolicyJumpHeight",
            locomotion_policy_jump_height,
            f32
        );
        override_field!(
            "LocomotionPolicyWalkSpeed",
            locomotion_policy_walk_speed,
            f32
        );
        override_field!("LocomotionPolicyRunSpeed", locomotion_policy_run_speed, f32);
        override_field!("LocomotionPolicyGravity", locomotion_policy_gravity, f32);
        override_field!("LocomotionPolicyMode", locomotion_policy_mode, u8);
        override_field!("EndEffectorIKDisabled", end_effector_ik_disabled, bool);
        override_field!("TextChatLocked", text_chat_locked, bool);
        override_field!("VoiceChatLocked", voice_chat_locked, bool);
        override_field!("MediaPlayerLocked", media_player_locked, bool);
        override_field!("CameraCaptureLocked", camera_capture_locked, bool);
        override_field!("PropGrabbingLocked", prop_grabbing_locked, bool);
        override_field!("SafeDisplayNamesForced", safe_display_names_forced, bool);
        override_field!("ContentRemovalLocked", content_removal_locked, bool);
        override_field!("ExternalLinksLocked", external_links_locked, bool);
        override_field!("AvatarHostingLocked", avatar_hosting_locked, bool);
        override_field!("VideoClipsLocked", video_clips_locked, bool);
        override_field!("KeepSharedMediaOnLeave", keep_shared_media_on_leave, bool);
        override_field!(
            "AvatarShareRequestsLocked",
            avatar_share_requests_locked,
            bool
        );
        override_field!("ImageMaxResolutionK", image_max_resolution_k, u8);
        override_field!("VideoClipMaxMegabytes", video_clip_max_megabytes, u16);
        override_field!("VideoClipMaxPerPlayer", video_clip_max_per_player, u8);
        override_field!("VideoClipCacheEnabled", video_clip_cache_enabled, bool);
        override_field!(
            "VideoClipCacheMaxMegabytes",
            video_clip_cache_max_megabytes,
            i32
        );
        override_field!(
            "VideoClipCacheServeMegabytesPerSecond",
            video_clip_cache_serve_megabytes_per_second,
            i32
        );
        override_string!("VideoClipCacheDirectory", video_clip_cache_directory);
        override_field!("ScreenShareLocked", screen_share_locked, bool);
        override_field!("ScreenShareMaxConcurrent", screen_share_max_concurrent, i32);
        override_field!(
            "ScreenShareMaxKilobitsPerSecond",
            screen_share_max_kilobits_per_second,
            i32
        );
        override_field!(
            "ScreenShareEgressMegabitsPerSecond",
            screen_share_egress_megabits_per_second,
            i32
        );
        override_field!("AvatarHostMaxMegabytes", avatar_host_max_megabytes, i32);
        override_field!("AvatarHostCacheMegabytes", avatar_host_cache_megabytes, i32);
        override_field!("StorageEnabled", storage_enabled, bool);
        override_string!("StorageBackend", storage_backend);
        override_field!(
            "StorageMaxBytesPerPlayer",
            storage_max_bytes_per_player,
            i32
        );
        override_field!("StorageMaxTotalMegabytes", storage_max_total_megabytes, i32);
        // StorageConnectionString is read directly from XML; the optional
        // BASIS_STORAGE_URL environment override is resolved at server startup
        // rather than written into this serializable configuration object.
        // This avoids persisting an environment-supplied DB password when an
        // administrator saves unrelated runtime configuration changes.
        override_string!("StorageSqlTable", storage_sql_table);
        override_field!(
            "ContentSphereLeaveTimeoutSeconds",
            content_sphere_leave_timeout_seconds,
            i32
        );
        override_field!(
            "ContentSphereDeletionTimerSeconds",
            content_sphere_deletion_timer_seconds,
            i32
        );
        override_field!("ApiEnabled", api_enabled, bool);
        override_string!("ApiHost", api_host);
        override_field!("ApiPort", api_port, u16);
        override_string!("ApiKey", api_key);

        if let Ok(value) = read_env("BasisUserRestrictionMode") {
            if let Some(mode) = BasisUserRestrictionMode::parse(&value) {
                self.basis_user_restriction_mode = mode;
            }
        }
        // Prefer the explicit deployment override over the legacy PascalCase name.
        // Never format VarError: NotUnicode contains the supplied secret value.
        let password = match read_env("BASIS_SERVER_PASSWORD") {
            Err(env::VarError::NotPresent) => read_env("Password"),
            value => value,
        };
        match password {
            Ok(value) if value.is_empty() => {
                anyhow::bail!("server password environment override must not be empty");
            }
            Ok(value) => self.password = value,
            Err(env::VarError::NotPresent) => {}
            Err(env::VarError::NotUnicode(_)) => {
                anyhow::bail!("server password environment override must be valid Unicode");
            }
        }
        Ok(())
    }

    pub fn is_secret_field_name(name: &str) -> bool {
        let name = name.to_ascii_lowercase();
        name.contains("password")
            || name.contains("apikey")
            || name.contains("secret")
            || name.contains("token")
            || name.contains("connectionstring")
    }

    pub fn field_names(&self) -> Vec<String> {
        serde_json::to_value(self)
            .ok()
            .and_then(|value| value.as_object().cloned())
            .map(|object| object.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub fn get_field(&self, name: &str) -> Option<String> {
        let value = serde_json::to_value(self).ok()?;
        let object = value.as_object()?;
        let (_, field) = object
            .iter()
            .find(|(field_name, _)| field_name.eq_ignore_ascii_case(name))?;
        Some(match field {
            serde_json::Value::String(value) => value.clone(),
            serde_json::Value::Bool(value) => value.to_string(),
            serde_json::Value::Number(value) => value.to_string(),
            serde_json::Value::Null => String::new(),
            other => other.to_string(),
        })
    }

    /// Storage handles are bound at startup; a live edit must not pretend to
    /// switch databases or enable a backend that was never initialized.
    pub fn set_live_field(&mut self, name: &str, value: &str) -> Result<()> {
        anyhow::ensure!(
            ![
                "PortMapping",
                "StorageEnabled",
                "StorageBackend",
                "StorageConnectionString",
                "StorageSqlTable"
            ]
            .iter()
            .any(|field| field.eq_ignore_ascii_case(name)),
            "{name} requires a server restart; edit the server XML configuration and restart"
        );
        let mut proposed = self.clone();
        proposed.set_field(name, value)?;
        proposed.validate_startup()?;
        *self = proposed;
        Ok(())
    }

    pub fn set_field(&mut self, name: &str, value: &str) -> Result<()> {
        let mut serialized = serde_json::to_value(&*self)?;
        let object = serialized
            .as_object_mut()
            .context("server configuration did not serialize as an object")?;
        let field_name = object
            .keys()
            .find(|field_name| field_name.eq_ignore_ascii_case(name))
            .cloned()
            .with_context(|| format!("unknown config field {name}"))?;
        let current = object
            .get(&field_name)
            .cloned()
            .context("configuration field disappeared during update")?;
        let updated = match current {
            serde_json::Value::Bool(_) => serde_json::Value::Bool(value.parse()?),
            serde_json::Value::Number(number) if number.is_f64() => {
                let parsed: f64 = value.parse()?;
                serde_json::Value::Number(
                    serde_json::Number::from_f64(parsed)
                        .context("floating-point config value must be finite")?,
                )
            }
            serde_json::Value::Number(number) if number.is_u64() => {
                serde_json::Value::Number(serde_json::Number::from(value.parse::<u64>()?))
            }
            serde_json::Value::Number(_) => {
                serde_json::Value::Number(serde_json::Number::from(value.parse::<i64>()?))
            }
            serde_json::Value::String(_)
                if field_name.eq_ignore_ascii_case("BasisUserRestrictionMode") =>
            {
                let mode = BasisUserRestrictionMode::parse(value)
                    .with_context(|| format!("invalid BasisUserRestrictionMode {value}"))?;
                serde_json::to_value(mode)?
            }
            serde_json::Value::String(_) => serde_json::Value::String(value.to_string()),
            _ => anyhow::bail!("unsupported config field type for {field_name}"),
        };
        object.insert(field_name, updated);
        *self = serde_json::from_value(serialized)?;
        Ok(())
    }
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    atomic_write_with(path, |file| file.write_all(bytes))
}

fn atomic_write_with(
    path: &Path,
    write: impl FnOnce(&mut fs::File) -> std::io::Result<()>,
) -> Result<()> {
    atomic_write_with_directory_sync(path, write, sync_parent_directory)
}

fn atomic_write_with_directory_sync(
    path: &Path,
    write: impl FnOnce(&mut fs::File) -> std::io::Result<()>,
    sync_directory: impl FnOnce(&Path) -> std::io::Result<()>,
) -> Result<()> {
    let resolved_path = resolve_config_path(path)
        .with_context(|| format!("resolving config {}", path.display()))?;
    let path = resolved_path.as_path();
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temporary = tempfile::Builder::new()
        .prefix(".basis-config-")
        .suffix(".tmp")
        .tempfile_in(parent)
        .with_context(|| format!("creating temporary config in {}", parent.display()))?;
    #[cfg(windows)]
    if path.exists() {
        // Match the destination's access policy before any serialized secrets
        // are written to the temporary file. Leave the original untouched if
        // the ACL cannot be copied.
        windows_security::Security::read(path)
            .and_then(|security| security.apply(temporary.path()))
            .with_context(|| format!("preserving config access rules for {}", path.display()))?;
    }
    write(temporary.as_file_mut())
        .with_context(|| format!("writing temporary config for {}", path.display()))?;

    if let Ok(metadata) = fs::metadata(path) {
        temporary
            .as_file()
            .set_permissions(metadata.permissions())
            .with_context(|| format!("preserving config permissions for {}", path.display()))?;
    }
    temporary
        .as_file_mut()
        .sync_all()
        .with_context(|| format!("syncing temporary config for {}", path.display()))?;

    // tempfile's persist performs an overwrite-capable same-directory replace
    // on Windows and Unix. A failed write/replace leaves the old config intact.
    temporary
        .persist(path)
        .map_err(|error| error.error)
        .with_context(|| format!("replacing config {}", path.display()))?;
    sync_directory(parent).with_context(|| {
        format!(
            "config {} was replaced, but syncing directory {} failed; crash durability is uncertain",
            path.display(),
            parent.display()
        )
    })?;
    Ok(())
}

fn sync_parent_directory(parent: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    fs::File::open(parent)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = parent;
    Ok(())
}

fn resolve_config_path(path: &Path) -> std::io::Result<std::path::PathBuf> {
    let mut resolved = path.to_path_buf();
    for _ in 0..40 {
        match fs::symlink_metadata(&resolved) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                let target = fs::read_link(&resolved)?;
                resolved = if target.is_absolute() {
                    target
                } else {
                    resolved.parent().unwrap_or(Path::new(".")).join(target)
                };
            }
            Ok(_) => return Ok(resolved),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(resolved),
            Err(error) => return Err(error),
        }
    }
    Err(std::io::Error::other("too many config symlinks"))
}

#[cfg(test)]
mod tests {
    #[test]
    fn v57_media_config_roundtrips_pascal_case_fields() {
        let config = super::ServerConfig {
            avatar_hosting_locked: true,
            video_clips_locked: true,
            image_max_resolution_k: 8,
            video_clip_max_megabytes: 512,
            video_clip_max_per_player: 6,
            screen_share_max_concurrent: 2,
            ..super::ServerConfig::default()
        };
        let xml = quick_xml::se::to_string(&config).unwrap();
        assert!(xml.contains("<ImageMaxResolutionK>8</ImageMaxResolutionK>"));
        assert!(xml.contains("<VideoClipMaxMegabytes>512</VideoClipMaxMegabytes>"));
        assert!(xml.contains("<AvatarHostingLocked>true</AvatarHostingLocked>"));
        let restored: super::ServerConfig = quick_xml::de::from_str(&xml).unwrap();
        assert_eq!(restored, config);
    }
    #[test]
    fn benchmark_fixtures_load_without_rewriting_frozen_config() {
        let fixtures = [
            include_str!("../../../../docs/performance/fixtures/avatar-cpu-only-server.xml"),
            include_str!("../../../../docs/performance/fixtures/avatar-1500-server.xml"),
        ];
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("basis-benchmark-config-{unique}"));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.xml");
        for fixture in fixtures {
            std::fs::write(&path, fixture).unwrap();
            super::ServerConfig::load_or_create(&path).unwrap();
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                fixture,
                "startup must preserve the benchmark's byte-for-byte config provenance"
            );
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn storage_initialization_fields_reject_live_edits_without_mutating_config() {
        let mut config = super::ServerConfig {
            use_auth: false,
            ..super::ServerConfig::default()
        };
        let before = serde_json::to_value(&config).unwrap();
        for (field, value) in [
            ("StorageEnabled", "false"),
            ("storagebackend", "sql"),
            ("StorageConnectionString", "postgres://test"),
            ("StorageSqlTable", "other"),
        ] {
            let error = config.set_live_field(field, value).unwrap_err();
            assert!(error.to_string().contains("restart"));
            assert_eq!(serde_json::to_value(&config).unwrap(), before);
        }
        config
            .set_live_field("StorageMaxBytesPerPlayer", "4096")
            .unwrap();
        assert_eq!(config.storage_max_bytes_per_player, 4096);
        config
            .set_live_field("StorageMaxTotalMegabytes", "32")
            .unwrap();
        assert_eq!(config.storage_max_total_megabytes, 32);
        config.set_field("StorageBackend", "sql").unwrap();
        assert_eq!(
            config.storage_backend, "sql",
            "offline/startup edits remain supported"
        );
    }

    #[test]
    fn live_auth_edits_reject_invalid_transitions_without_mutating_saved_settings() {
        let mut config = ServerConfig {
            use_auth: false,
            ..ServerConfig::default()
        };
        for password in ["", " \t "] {
            config.set_live_field("Password", password).unwrap();
            let before = config.clone();
            assert!(config.set_live_field("useauth", "true").is_err());
            assert_eq!(config, before);
        }

        config
            .set_live_field("Password", "live-test-password")
            .unwrap();
        config.set_live_field("UseAuth", "true").unwrap();
        for password in ["", " \t "] {
            let before = config.clone();
            assert!(config.set_live_field("password", password).is_err());
            assert_eq!(config, before);
        }

        let dir = std::env::temp_dir().join(format!("basis-live-auth-{}", uuid::Uuid::new_v4()));
        let path = dir.join("config.xml");
        config.save(&path).unwrap();
        let restored = ServerConfig::load_or_create(&path).unwrap();
        restored.validate_auth().unwrap();
        assert!(restored.use_auth);
        assert_eq!(restored.password, "live-test-password");

        config.set_live_field("UseAuth", "false").unwrap();
        config.set_live_field("Password", "").unwrap();
        config.validate_auth().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn basisvr_restriction_modes_and_new_policy_fields_roundtrip() {
        use super::*;
        for (name, mode, number) in [
            ("Normal", BasisUserRestrictionMode::Normal, 0),
            ("BanList", BasisUserRestrictionMode::BanList, 1),
            ("AllowList", BasisUserRestrictionMode::AllowList, 2),
            ("RejoinOnly", BasisUserRestrictionMode::RejoinOnly, 3),
        ] {
            let xml = format!("<Configuration><BasisUserRestrictionMode>{name}</BasisUserRestrictionMode><GifsLocked>true</GifsLocked><LocomotionPolicyFields>31</LocomotionPolicyFields><LocomotionPolicyWalkSpeed>12.5</LocomotionPolicyWalkSpeed></Configuration>");
            let config: ServerConfig = quick_xml::de::from_str(&xml).unwrap();
            assert_eq!(config.basis_user_restriction_mode, mode);
            assert_eq!(mode as u8, number);
            assert!(config.gifs_locked);
            assert_eq!(config.locomotion_policy_fields, 31);
            assert_eq!(config.locomotion_policy_walk_speed, 12.5);
            assert_eq!(config.locomotion_policy_run_speed, 4.0);
            let saved = quick_xml::se::to_string(&config).unwrap();
            assert!(saved.contains(&format!(
                "<BasisUserRestrictionMode>{name}</BasisUserRestrictionMode>"
            )));
            assert_eq!(
                quick_xml::de::from_str::<ServerConfig>(&saved).unwrap(),
                config
            );
        }
        for (legacy, canonical) in [
            ("None", "Normal"),
            ("WhiteList", "AllowList"),
            ("BlackList", "BanList"),
        ] {
            let xml = format!("<Configuration><BasisUserRestrictionMode>{legacy}</BasisUserRestrictionMode></Configuration>");
            let config: ServerConfig = quick_xml::de::from_str(&xml).unwrap();
            assert_eq!(
                config.get_field("BasisUserRestrictionMode").unwrap(),
                canonical
            );
        }
    }

    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn upload_budget_defaults_and_xml_environment_roundtrip() {
        assert_eq!(
            ServerConfig::default().max_upload_bytes_per_second_per_player,
            131072
        );
        let mut config: ServerConfig = quick_xml::de::from_str("<Configuration/>").unwrap();
        assert_eq!(config.max_upload_bytes_per_second_per_player, 131072);
        config
            .process_environment_overrides_with(|name| {
                (name == "MaxUploadBytesPerSecondPerPlayer")
                    .then_some("0".to_owned())
                    .ok_or(env::VarError::NotPresent)
            })
            .unwrap();
        assert_eq!(config.max_upload_bytes_per_second_per_player, 0);
        let xml = quick_xml::se::to_string(&config).unwrap();
        assert!(
            xml.contains("<MaxUploadBytesPerSecondPerPlayer>0</MaxUploadBytesPerSecondPerPlayer>")
        );
        let restored: ServerConfig = quick_xml::de::from_str(&xml).unwrap();
        assert_eq!(restored.max_upload_bytes_per_second_per_player, 0);
        assert_eq!(restored.max_scene_relay_megabits_per_second_per_player, 0);
    }

    #[test]
    fn v59_configuration_fields_support_xml_and_environment_overrides() {
        let mut config: ServerConfig = quick_xml::de::from_str("<Configuration/>").unwrap();
        assert!(config.port_mapping);
        assert_eq!(config.max_pending_logins_per_address, 32);
        assert_eq!(config.max_pending_logins, 4096);
        assert!(!config.keep_shared_media_on_leave);
        assert!(!config.avatar_share_requests_locked);
        config
            .process_environment_overrides_with(|name| match name {
                "PortMapping" => Ok("false".into()),
                "MaxPendingLoginsPerAddress" => Ok("12".into()),
                "MaxPendingLogins" => Ok("1024".into()),
                "KeepSharedMediaOnLeave" | "AvatarShareRequestsLocked" => Ok("true".into()),
                _ => Err(env::VarError::NotPresent),
            })
            .unwrap();
        let xml = quick_xml::se::to_string(&config).unwrap();
        let restored: ServerConfig = quick_xml::de::from_str(&xml).unwrap();
        assert!(!restored.port_mapping);
        assert_eq!(restored.max_pending_logins_per_address, 12);
        assert_eq!(restored.max_pending_logins, 1024);
        assert!(restored.keep_shared_media_on_leave);
        assert!(restored.avatar_share_requests_locked);
        assert!(config.set_live_field("PortMapping", "true").is_err());
    }

    #[test]
    fn compact_merged_toggle_defaults_true_with_xml_and_env_roundtrip() {
        // BasisVR parity default: CompactMerged send is on unless disabled.
        assert!(ServerConfig::default().compact_merged);
        // Missing element in older config files falls back to the default.
        let config: ServerConfig =
            quick_xml::de::from_str("<Configuration><GifsLocked>true</GifsLocked></Configuration>")
                .unwrap();
        assert!(config.compact_merged);
        // Explicit BasisVR-style element disables it.
        let config: ServerConfig = quick_xml::de::from_str(
            "<Configuration><CompactMerged>false</CompactMerged></Configuration>",
        )
        .unwrap();
        assert!(!config.compact_merged);
        let mut config = ServerConfig::default();
        config
            .process_environment_overrides_with(|name| {
                (name == "CompactMerged")
                    .then_some("false".to_owned())
                    .ok_or(env::VarError::NotPresent)
            })
            .unwrap();
        assert!(!config.compact_merged);
        assert_eq!(config.get_field("CompactMerged").unwrap(), "false");
    }

    #[test]
    fn password_environment_precedence_and_rejection() {
        let mut config = ServerConfig {
            password: "xml-password".to_string(),
            ..ServerConfig::default()
        };
        let apply = |config: &mut ServerConfig, legacy: Option<&str>, explicit: Option<&str>| {
            config.process_environment_overrides_with(|name| {
                let value = match name {
                    "Password" => legacy,
                    "BASIS_SERVER_PASSWORD" => explicit,
                    _ => None,
                };
                value.map(str::to_owned).ok_or(env::VarError::NotPresent)
            })
        };
        apply(&mut config, None, None).unwrap();
        assert_eq!(config.password, "xml-password");
        apply(&mut config, Some("legacy-password"), None).unwrap();
        assert_eq!(config.password, "legacy-password");
        apply(
            &mut config,
            Some("legacy-password"),
            Some(" explicit-password "),
        )
        .unwrap();
        assert_eq!(config.password, " explicit-password ");
        for (legacy, explicit) in [(Some(""), None), (None, Some(""))] {
            let error = apply(&mut config, legacy, explicit).unwrap_err();
            assert_eq!(
                error.to_string(),
                "server password environment override must not be empty"
            );
            assert_eq!(config.password, " explicit-password ");
        }
        // A higher-precedence empty override fails rather than falling back.
        assert!(apply(&mut config, Some("legacy-password"), Some("")).is_err());
        apply(&mut config, Some(""), Some("explicit-password")).unwrap();
        assert_eq!(config.password, "explicit-password");
    }

    #[test]
    fn auth_configuration_fails_closed_and_requires_an_explicit_choice() {
        let default = ServerConfig::default();
        assert!(default.use_auth);
        assert!(default.password.is_empty());
        assert!(default.validate_auth().is_err());

        for xml in [
            "<Configuration><Password/></Configuration>",
            "<Configuration><Password>   </Password></Configuration>",
            "<Configuration/>",
        ] {
            let config: ServerConfig = quick_xml::de::from_str(xml).unwrap();
            assert!(config.validate_auth().is_err(), "XML: {xml}");
        }

        let public: ServerConfig = quick_xml::de::from_str(
            "<Configuration><UseAuth>false</UseAuth><Password/></Configuration>",
        )
        .unwrap();
        public.validate_auth().unwrap();
        let saved = quick_xml::se::to_string(&public).unwrap();
        let restored: ServerConfig = quick_xml::de::from_str(&saved).unwrap();
        assert!(!restored.use_auth);
        assert!(restored.password.is_empty());
        restored.validate_auth().unwrap();

        let explicit_default: ServerConfig = quick_xml::de::from_str(
            "<Configuration><Password>default_password</Password></Configuration>",
        )
        .unwrap();
        explicit_default.validate_auth().unwrap();

        let mut config = ServerConfig::default();
        config
            .process_environment_overrides_with(|name| match name {
                "BASIS_SERVER_PASSWORD" => Ok("".to_owned()),
                _ => Err(env::VarError::NotPresent),
            })
            .unwrap_err();
        assert!(config.password.is_empty());
        assert!(config.use_auth);
    }

    #[test]
    fn environment_password_overrides_xml_and_public_mode_is_explicit() {
        let mut config: ServerConfig = quick_xml::de::from_str(
            "<Configuration><Password>xml-secret</Password></Configuration>",
        )
        .unwrap();
        config
            .process_environment_overrides_with(|name| match name {
                "BASIS_SERVER_PASSWORD" => Ok("environment-secret".to_owned()),
                _ => Err(env::VarError::NotPresent),
            })
            .unwrap();
        assert_eq!(config.password, "environment-secret");
        config.validate_auth().unwrap();

        let mut public: ServerConfig = quick_xml::de::from_str(
            "<Configuration><UseAuth>false</UseAuth><Password/></Configuration>",
        )
        .unwrap();
        public
            .process_environment_overrides_with(|_| Err(env::VarError::NotPresent))
            .unwrap();
        public.validate_auth().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn non_unicode_password_environment_error_is_redacted() {
        use std::os::unix::ffi::OsStringExt;
        for field in ["Password", "BASIS_SERVER_PASSWORD"] {
            let mut config = ServerConfig::default();
            let error = config
                .process_environment_overrides_with(|name| {
                    if name == field {
                        Err(env::VarError::NotUnicode(std::ffi::OsString::from_vec(
                            b"private-value\xff".to_vec(),
                        )))
                    } else {
                        Err(env::VarError::NotPresent)
                    }
                })
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                "server password environment override must be valid Unicode"
            );
            assert!(config.password.is_empty());
        }
    }

    #[test]
    fn rust_server_defaults_are_sane() {
        let config = ServerConfig::default();
        assert_eq!(config.peer_limit, u16::MAX as i32);
        assert_eq!(config.set_port, 4296);
        assert!(config.password.is_empty());
        assert_eq!(config.config_version, ServerConfig::CURRENT_CONFIG_VERSION);
        assert_eq!(
            config.company_name,
            crate::application::DEFAULT_COMPANY_NAME
        );
        assert_eq!(
            config.product_name,
            crate::application::DEFAULT_PRODUCT_NAME
        );
        assert!(config.use_auth);
        assert!(config.use_auth_identity);
        assert!(config.nat_punch_enabled);
        assert!(config.worlds_locked);
        assert!(!config.avatars_locked);
        assert!(!config.health_include_extended_metrics);
        assert!(config.enable_avatar_bundle_zstd);
        assert!(!config.avatar_bundle_zstd_delta_bundles);
        assert_eq!(config.avatar_bundle_zstd_level, -5);
    }

    #[test]
    fn nat_punch_defaults_on_for_existing_configs_but_preserves_explicit_opt_out() {
        let omitted: ServerConfig = quick_xml::de::from_str("<Configuration/>").unwrap();
        assert!(omitted.nat_punch_enabled);
        let disabled: ServerConfig = quick_xml::de::from_str(
            "<Configuration><NatPunchEnabled>false</NatPunchEnabled></Configuration>",
        )
        .unwrap();
        assert!(!disabled.nat_punch_enabled);
    }

    #[test]
    fn config_round_trips_xml() {
        let config = ServerConfig::default();
        let xml = quick_xml::se::to_string(&config).unwrap();
        assert!(xml.contains("<SetPort>4296</SetPort>"));
        assert!(xml.contains("<ServerName>Basis Server</ServerName>"));
        assert!(xml.contains("<CompanyName>Basis Unity</CompanyName>"));
        assert!(xml.contains("<ProductName>Basis Unity</ProductName>"));
        assert!(xml.contains("<BSRSMillisecondDefaultInterval>50</BSRSMillisecondDefaultInterval>"));
        assert!(xml.contains("<IPv4Address>0.0.0.0</IPv4Address>"));
        assert!(xml.contains("<EndEffectorIKDisabled>false</EndEffectorIKDisabled>"));
        assert!(xml.contains("<HealthIncludeExtendedMetrics>false</HealthIncludeExtendedMetrics>"));
        assert!(xml.contains("<EnableAvatarBundleZstd>true</EnableAvatarBundleZstd>"));
        assert!(xml.contains("<AvatarBundleZstdLevel>-5</AvatarBundleZstdLevel>"));
        assert!(xml.contains("<EnableComputeOffload>false</EnableComputeOffload>"));
        let parsed: ServerConfig = quick_xml::de::from_str(&xml).unwrap();
        assert_eq!(parsed, config);

        // Saved user choices continue to override the new defaults.
        let explicit = xml
            .replace(
                "<EnableAvatarBundleZstd>true</EnableAvatarBundleZstd>",
                "<EnableAvatarBundleZstd>false</EnableAvatarBundleZstd>",
            )
            .replace(
                "<AvatarBundleZstdLevel>-5</AvatarBundleZstdLevel>",
                "<AvatarBundleZstdLevel>-2</AvatarBundleZstdLevel>",
            )
            .replace(
                "<EnableComputeOffload>false</EnableComputeOffload>",
                "<EnableComputeOffload>true</EnableComputeOffload>",
            );
        let explicit: ServerConfig = quick_xml::de::from_str(&explicit).unwrap();
        assert!(!explicit.enable_avatar_bundle_zstd);
        assert_eq!(explicit.avatar_bundle_zstd_level, -2);
        assert!(explicit.enable_compute_offload);

        // Older configs without the fields receive the current defaults.
        let omitted = xml
            .replace("<EnableAvatarBundleZstd>true</EnableAvatarBundleZstd>", "")
            .replace("<AvatarBundleZstdLevel>-5</AvatarBundleZstdLevel>", "")
            .replace("<EnableComputeOffload>false</EnableComputeOffload>", "");
        let omitted: ServerConfig = quick_xml::de::from_str(&omitted).unwrap();
        assert!(omitted.enable_avatar_bundle_zstd);
        assert_eq!(omitted.avatar_bundle_zstd_level, -5);
        assert!(!omitted.enable_compute_offload);
    }

    #[test]
    fn dynamic_config_access_covers_current_fields() {
        let mut config = ServerConfig::default();
        assert!(config
            .field_names()
            .iter()
            .any(|name| name == "AvatarBundleZstdLevel"));
        assert_eq!(
            config.get_field("BSRMaxDegreeOfParallelism").as_deref(),
            Some("0")
        );
        config.set_field("AvatarBundleZstdLevel", "-2").unwrap();
        config.set_field("EnableAvatarBundleZstd", "false").unwrap();
        config.set_field("ImagePickupRangeMeters", "42.5").unwrap();
        config.set_field("CompanyName", "Custom Company").unwrap();
        config.set_field("ProductName", "Custom Product").unwrap();
        config
            .set_field("HealthIncludeExtendedMetrics", "true")
            .unwrap();
        config
            .set_field("BasisUserRestrictionMode", "blacklist")
            .unwrap();
        assert_eq!(config.avatar_bundle_zstd_level, -2);
        assert!(!config.enable_avatar_bundle_zstd);
        assert_eq!(config.image_pickup_range_meters, 42.5);
        assert_eq!(config.company_name, "Custom Company");
        assert_eq!(config.product_name, "Custom Product");
        assert!(config.health_include_extended_metrics);
        assert_eq!(
            config.basis_user_restriction_mode,
            BasisUserRestrictionMode::BlackList
        );
        assert!(config.set_field("DefinitelyNotAField", "1").is_err());
        assert!(ServerConfig::is_secret_field_name("ApiKey"));
        assert!(ServerConfig::is_secret_field_name(
            "StorageConnectionString"
        ));
        assert!(ServerConfig::is_secret_field_name("Password"));
    }

    #[test]
    fn current_config_heals_missing_extended_metrics_field() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("basis-config-heal-test-{unique}"));
        let path = dir.join("config.xml");
        std::fs::create_dir_all(&dir).unwrap();

        let config = ServerConfig::default();
        config.save(&path).unwrap();
        let xml = std::fs::read_to_string(&path).unwrap().replace(
            "  <HealthIncludeExtendedMetrics>false</HealthIncludeExtendedMetrics>\n",
            "",
        );
        std::fs::write(&path, xml).unwrap();

        let loaded = ServerConfig::load_or_create(&path).unwrap();
        assert!(!loaded.health_include_extended_metrics);
        let healed = std::fs::read_to_string(&path).unwrap();
        assert!(
            healed.contains("<HealthIncludeExtendedMetrics>false</HealthIncludeExtendedMetrics>")
        );

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn legacy_config_migration_preserves_public_choice_and_requires_auth_password() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("basis-auth-migration-{unique}"));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.xml");

        std::fs::write(
            &path,
            "<Configuration><ConfigVersion>16</ConfigVersion><Password/><UseAuth>false</UseAuth></Configuration>",
        )
        .unwrap();
        let public = ServerConfig::load_or_create(&path).unwrap();
        assert_eq!(public.config_version, ServerConfig::CURRENT_CONFIG_VERSION);
        public.validate_auth().unwrap();

        std::fs::write(
            &path,
            "<Configuration><ConfigVersion>16</ConfigVersion></Configuration>",
        )
        .unwrap();
        let protected = ServerConfig::load_or_create(&path).unwrap();
        assert_eq!(
            protected.config_version,
            ServerConfig::CURRENT_CONFIG_VERSION
        );
        assert!(protected.validate_auth().is_err());

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn missing_config_is_created() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("basis-config-test-{unique}"));
        let path = dir.join("config.xml");
        let config = ServerConfig::load_or_create(&path).unwrap();
        assert_eq!(config.set_port, 4296);
        assert!(path.exists());

        let xml = std::fs::read_to_string(&path).unwrap();
        assert!(xml.starts_with("<Configuration>\n"));
        assert!(
            xml.contains("\n  <ConfigVersion>20</ConfigVersion>\n  <PeerLimit>65535</PeerLimit>\n")
        );
        assert!(xml.contains(
            "\n  <CompanyName>Basis Unity</CompanyName>\n  <ProductName>Basis Unity</ProductName>\n"
        ));
        assert!(xml.ends_with("\n</Configuration>\n"));

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn config_save_atomically_replaces_and_reloads_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.xml");
        let mut config = ServerConfig {
            use_auth: false,
            ..ServerConfig::default()
        };
        config.save(&path).unwrap();
        config.server_name = "updated server".into();
        config.save(&path).unwrap();

        let loaded = ServerConfig::load_or_create(&path).unwrap();
        assert_eq!(loaded.server_name, "updated server");
        assert!(!loaded.use_auth);
    }

    #[test]
    fn failed_config_write_preserves_previous_valid_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.xml");
        let previous = b"<Configuration><UseAuth>false</UseAuth></Configuration>\n";
        std::fs::write(&path, previous).unwrap();

        let error = atomic_write_with(&path, |_file| {
            Err(std::io::Error::other("injected config write failure"))
        })
        .unwrap_err();

        assert!(error.to_string().contains("writing temporary config"));
        assert_eq!(std::fs::read(&path).unwrap(), previous);
        assert!(ServerConfig::load_or_create(&path)
            .unwrap()
            .validate_auth()
            .is_ok());
    }

    #[test]
    fn directory_sync_failure_reports_uncertain_durability_after_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.xml");
        std::fs::write(&path, b"previous").unwrap();

        let error = atomic_write_with_directory_sync(
            &path,
            |file| file.write_all(b"replacement"),
            |_| Err(std::io::Error::other("injected directory sync failure")),
        )
        .unwrap_err();

        assert!(error.to_string().contains("was replaced"));
        assert!(error.to_string().contains("crash durability is uncertain"));
        assert_eq!(std::fs::read(&path).unwrap(), b"replacement");
    }

    #[test]
    fn startup_rejects_unsupported_api_but_accepts_auth_and_public_modes() {
        let protected = ServerConfig {
            password: "configured password".into(),
            ..ServerConfig::default()
        };
        protected.validate_startup().unwrap();

        let public = ServerConfig {
            use_auth: false,
            ..ServerConfig::default()
        };
        public.validate_startup().unwrap();

        let unsupported_api = ServerConfig {
            api_enabled: true,
            use_auth: false,
            ..ServerConfig::default()
        };
        let error = unsupported_api.validate_startup().unwrap_err().to_string();
        assert!(error.contains("ApiEnabled=true"));
        assert!(error.contains("set ApiEnabled=false"));

        let mut live = public.clone();
        assert!(live.set_live_field("ApiEnabled", "true").is_err());
        assert!(!live.api_enabled);
    }
}
