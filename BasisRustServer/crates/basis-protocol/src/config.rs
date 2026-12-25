use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{env, fmt, fs, io::Write, path::Path};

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

impl fmt::Display for BasisUserRestrictionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// A few console settings can be staged for the next start. Fields that would
/// invalidate a running service or session must be changed in the XML instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiveEditPolicy {
    Live,
    RestartToApply,
    StartupOnly,
}

trait ConfigField: fmt::Display + Sized {
    fn parse_field(value: &str) -> Result<Self>;
}

macro_rules! scalar_fields {
    ($($ty:ty),*) => {$(
        impl ConfigField for $ty {
            fn parse_field(value: &str) -> Result<Self> {
                Ok(value.parse()?)
            }
        }
    )*};
}
scalar_fields!(bool, u8, u16, u64, i32, String);

impl ConfigField for f32 {
    fn parse_field(value: &str) -> Result<Self> {
        let parsed = value.parse::<Self>()?;
        anyhow::ensure!(
            parsed.is_finite(),
            "floating-point config value must be finite"
        );
        Ok(parsed)
    }
}

impl ConfigField for BasisUserRestrictionMode {
    fn parse_field(value: &str) -> Result<Self> {
        Self::parse(value).context("invalid BasisUserRestrictionMode")
    }
}

// The XML spelling, type, default and edit policy belong together. All dynamic
// lookups use the declared type, even when a signed value happens to be positive.
macro_rules! define_server_config {
    ($(
        $(#[$doc:meta])*
        $field:ident: $ty:ty = $default:expr => $name:literal $(| $alias:literal)*, $policy:ident;
    )*) => {
        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
        #[serde(rename = "Configuration", default)]
        pub struct ServerConfig {
            $(
                $(#[$doc])*
                #[serde(rename = $name $(, alias = $alias)*)]
                pub $field: $ty,
            )*
        }

        impl Default for ServerConfig {
            fn default() -> Self {
                Self { $($field: $default,)* }
            }
        }

        impl ServerConfig {
            pub const FIELD_NAMES: &'static [&'static str] = &[$($name,)*];

            pub fn field_names(&self) -> Vec<String> {
                Self::FIELD_NAMES.iter().map(|name| (*name).to_owned()).collect()
            }

            pub fn live_edit_policy(name: &str) -> Option<LiveEditPolicy> {
                $(if name.eq_ignore_ascii_case($name) {
                    return Some(LiveEditPolicy::$policy);
                })*
                None
            }

            /// Borrow the field directly so display and completion never need
            /// to serialize the entire configuration, including its secrets.
            pub fn get_field(&self, name: &str) -> Option<&dyn fmt::Display> {
                $(if name.eq_ignore_ascii_case($name) {
                    return Some(&self.$field);
                })*
                None
            }

            pub fn set_field(&mut self, name: &str, value: &str) -> Result<()> {
                $(if name.eq_ignore_ascii_case($name) {
                    self.$field = <$ty as ConfigField>::parse_field(value)?;
                    return Ok(());
                })*
                anyhow::bail!("unknown config field {name}")
            }

            fn apply_overrides(&mut self, read_env: &impl Fn(&str) -> Result<String, env::VarError>) {
                $(
                    if let Some(value) = field_override($name, read_env) {
                        if let Ok(parsed) = <$ty as ConfigField>::parse_field(&value) {
                            self.$field = parsed;
                        }
                    }
                )*
            }
        }
    };
}

fn field_override(
    name: &str,
    read_env: &impl Fn(&str) -> Result<String, env::VarError>,
) -> Option<String> {
    match name {
        // Password has explicit precedence and redacted errors below. The
        // storage URL is resolved at startup and must never leak into a save.
        "Password" | "StorageConnectionString" => None,
        "Ipv6Enabled" => read_env("IPv6Enabled").or_else(|_| read_env(name)).ok(),
        _ => read_env(name).ok(),
    }
}

define_server_config! {
    config_version: i32 = Self::CURRENT_CONFIG_VERSION => "ConfigVersion", Live;
    peer_limit: i32 = u16::MAX as i32 => "PeerLimit", Live;
    network_stack_id: String = String::new() => "NetworkStackId", RestartToApply;
    set_port: u16 = 4296 => "SetPort", RestartToApply;
    server_name: String = "Basis Server".to_string() => "ServerName", Live;
    server_motd: String = String::new() => "ServerMotd", Live;
    /// Signed into the protocol-56 DID login transcript (BasisVR ServerUUID).
    server_uuid: String = String::new() => "ServerUuid", StartupOnly;
    company_name: String = crate::application::DEFAULT_COMPANY_NAME.to_string() => "CompanyName", Live;
    product_name: String = crate::application::DEFAULT_PRODUCT_NAME.to_string() => "ProductName", Live;
    use_native_sockets: bool = true => "UseNativeSockets", RestartToApply;
    nat_punch_enabled: bool = true => "NatPunchEnabled", StartupOnly;
    ping_interval: i32 = 1500 => "PingInterval", StartupOnly;
    disconnect_timeout: i32 = 30000 => "DisconnectTimeout", StartupOnly;
    simulate_packet_loss: bool = false => "SimulatePacketLoss", Live;
    simulate_latency: bool = false => "SimulateLatency", Live;
    simulation_packet_loss_chance: i32 = 10 => "SimulationPacketLossChance", Live;
    simulation_min_latency: i32 = 50 => "SimulationMinLatency", Live;
    simulation_max_latency: i32 = 150 => "SimulationMaxLatency", Live;
    reconnect_delay: i32 = 500 => "ReconnectDelay", Live;
    max_connect_attempts: i32 = 10 => "MaxConnectAttempts", Live;
    reuse_addresss: bool = false => "ReuseAddresss", Live;
    dont_route: bool = false => "DontRoute", Live;
    enable_statistics: bool = true => "EnableStatistics", Live;
    ipv6_enabled: bool = true => "Ipv6Enabled" | "IPv6Enabled", RestartToApply;
    mtu_override: i32 = 0 => "MtuOverride", StartupOnly;
    mtu_discovery: bool = true => "MtuDiscovery", StartupOnly;
    /// Send-side CompactMerged toggle, matching BasisVR `LNLTransportConfig`.
    /// Defaults to true; when false the server packs qualifying batches as
    /// classic LiteNetLib Merged datagrams instead.
    compact_merged: bool = true => "CompactMerged", Live;
    disconnect_on_unreachable: bool = false => "DisconnectOnUnreachable", Live;
    allow_peer_address_change: bool = true => "AllowPeerAddressChange", Live;
    has_file_support: bool = true => "HasFileSupport", RestartToApply;
    health_check_host: String = "localhost".to_string() => "HealthCheckHost", RestartToApply;
    health_check_port: u16 = 10666 => "HealthCheckPort", RestartToApply;
    health_path: String = "/health".to_string() => "HealthPath", RestartToApply;
    health_include_bsr_profiling: bool = false => "HealthIncludeBSRProfiling" | "HealthIncludeBsrProfiling", Live;
    health_include_extended_metrics: bool = false => "HealthIncludeExtendedMetrics", Live;
    idle_memory_reclaim_enabled: bool = true => "IdleMemoryReclaimEnabled", Live;
    idle_memory_reclaim_settle_seconds: i32 = 30 => "IdleMemoryReclaimSettleSeconds", Live;
    idle_memory_reclaim_minimum_peak: i32 = 8 => "IdleMemoryReclaimMinimumPeak", Live;
    bsrsmillisecond_default_interval: i32 = 50 => "BSRSMillisecondDefaultInterval" | "BsrsmillisecondDefaultInterval", Live;
    bsrbase_multiplier: i32 = 1 => "BSRBaseMultiplier" | "BsrbaseMultiplier", Live;
    bsrsincrease_rate: f32 = 0.005 => "BSRSIncreaseRate" | "BsrsincreaseRate", Live;
    bsrslowest_send_rate: f32 = 2.55 => "BSRSlowestSendRate" | "BsrslowestSendRate", Live;
    distance_update_interval_ticks: i32 = 125 => "DistanceUpdateIntervalTicks", Live;
    enable_compute_offload: bool = false => "EnableComputeOffload", StartupOnly;
    compute_device: String = String::new() => "ComputeDevice", StartupOnly;
    compute_distance_update_interval_ticks: i32 = 32 => "ComputeDistanceUpdateIntervalTicks", Live;
    high_quality_distance: f32 = 10.0 => "HighQualityDistance", Live;
    medium_quality_distance: f32 = 20.0 => "MediumQualityDistance", Live;
    low_quality_distance: f32 = 40.0 => "LowQualityDistance", Live;
    override_auto_discovery_of_ipv: bool = false => "OverrideAutoDiscoveryOfIpv", RestartToApply;
    ipv4_address: String = "0.0.0.0".to_string() => "IPv4Address" | "Ipv4Address", RestartToApply;
    ipv6_address: String = "::1".to_string() => "IPv6Address" | "Ipv6Address", RestartToApply;
    /// Authentication requires an explicitly configured secret or a public server.
    password: String = String::new() => "Password", Live;
    use_auth: bool = true => "UseAuth", Live;
    use_auth_identity: bool = true => "UseAuthIdentity", Live;
    basis_user_restriction_mode: BasisUserRestrictionMode = BasisUserRestrictionMode::None => "BasisUserRestrictionMode", Live;
    how_many_duplicate_auth_can_exist: i32 = 2 => "HowManyDuplicateAuthCanExist", Live;
    auth_validation_time_out_miliseconds: i32 = 9000 => "AuthValidationTimeOutMiliseconds", Live;
    enable_console: bool = true => "EnableConsole", RestartToApply;
    disable_write_unless_admin_persistent_flag: bool = true => "DisableWriteUnlessAdminPersistentFlag", Live;
    disable_read_unless_admin_persistent_flag: bool = false => "DisableReadUnlessAdminPersistentFlag", Live;
    enable_avatar_bundle_compression: bool = true => "EnableAvatarBundleCompression", Live;
    avatar_bundle_min_messages: i32 = 2 => "AvatarBundleMinMessages", Live;
    avatar_bundle_min_bytes: i32 = 128 => "AvatarBundleMinBytes", Live;
    enable_avatar_bundle_zstd: bool = true => "EnableAvatarBundleZstd", Live;
    avatar_bundle_zstd_delta_bundles: bool = false => "AvatarBundleZstdDeltaBundles", Live;
    avatar_bundle_zstd_level: i32 = -5 => "AvatarBundleZstdLevel", Live;
    avatar_bundle_zstd_max_shed_tier: i32 = 1 => "AvatarBundleZstdMaxShedTier", Live;
    enable_avatar_delta_compression: bool = true => "EnableAvatarDeltaCompression", Live;
    avatar_delta_keyframe_interval_ms: i32 = 500 => "AvatarDeltaKeyframeIntervalMs", Live;
    avatar_delta_keyframe_max_interval_ms: i32 = 2000 => "AvatarDeltaKeyframeMaxIntervalMs", Live;
    strip_additional_data_at_low_quality: bool = true => "StripAdditionalDataAtLowQuality", Live;
    enable_uplink_avatar_delta: bool = true => "EnableUplinkAvatarDelta", Live;
    image_cache_enabled: bool = true => "ImageCacheEnabled", Live;
    image_cache_max_megabytes: i32 = 512 => "ImageCacheMaxMegabytes", Live;
    image_cache_minimum_per_owner_megabytes: i32 = 32 => "ImageCacheMinimumPerOwnerMegabytes", Live;
    image_share_egress_megabits_per_second: i32 = 200 => "ImageShareEgressMegabitsPerSecond", Live;
    image_share_download_megabits_per_second: i32 = 200 => "ImageShareDownloadMegabitsPerSecond", Live;
    image_share_egress_enforcement_percent: i32 = 150 => "ImageShareEgressEnforcementPercent", Live;
    image_pickup_range_meters: f32 = 64.0 => "ImagePickupRangeMeters", Live;
    enable_bsrprofiling: bool = false => "EnableBSRProfiling" | "EnableBsrprofiling", Live;
    log_connection_handshake: bool = false => "LogConnectionHandshake", Live;
    bsrmax_degree_of_parallelism: i32 = 0 => "BSRMaxDegreeOfParallelism" | "BsrmaxDegreeOfParallelism", Live;
    bsrsend_phase_budget_percent: i32 = 0 => "BSRSendPhaseBudgetPercent" | "BsrsendPhaseBudgetPercent", Live;
    bsrmax_slice_count: i32 = 0 => "BSRMaxSliceCount" | "BsrmaxSliceCount", Live;
    voice_frame_duration_ms: i32 = 20 => "VoiceFrameDurationMs", Live;
    disallow_headless: bool = false => "DisallowHeadless", Live;
    avatars_locked: bool = false => "AvatarsLocked", Live;
    props_locked: bool = false => "PropsLocked", Live;
    worlds_locked: bool = true => "WorldsLocked", Live;
    servers_locked: bool = false => "ServersLocked", Live;
    third_person_disabled: bool = false => "ThirdPersonDisabled", Live;
    additional_avatar_data_lock: bool = false => "AdditionalAvatarDataLock", Live;
    camera_metadata_disallow_mask: u8 = 0 => "CameraMetadataDisallowMask", Live;
    crash_reporting_enabled: bool = true => "CrashReportingEnabled", Live;
    max_microphone_range_meters: f32 = 25.0 => "MaxMicrophoneRangeMeters", Live;
    max_hearing_range_meters: f32 = 25.0 => "MaxHearingRangeMeters", Live;
    min_avatar_eye_height_meters: f32 = 0.1 => "MinAvatarEyeHeightMeters", Live;
    max_avatar_eye_height_meters: f32 = 100.0 => "MaxAvatarEyeHeightMeters", Live;
    max_content_spheres_per_player: i32 = 32 => "MaxContentSpheresPerPlayer", Live;
    content_sphere_leave_timeout_seconds: i32 = 60 => "ContentSphereLeaveTimeoutSeconds", Live;
    content_sphere_deletion_timer_seconds: i32 = 0 => "ContentSphereDeletionTimerSeconds", Live;
    max_network_ids_per_player: i32 = 32768 => "MaxNetworkIdsPerPlayer", Live;
    max_loaded_resources_per_player: i32 = 16384 => "MaxLoadedResourcesPerPlayer", Live;
    /// Authenticated application-data uploads before fanout; 0 disables admission.
    /// Images retain their separate client-advertised allowance. Transport/control bytes are excluded.
    max_upload_bytes_per_second_per_player: u64 = 128 * 1024 => "MaxUploadBytesPerSecondPerPlayer", Live;
    max_scene_relay_megabits_per_second_per_player: i32 = 0 => "MaxSceneRelayMegabitsPerSecondPerPlayer", Live;
    playspace_mover_locked: bool = false => "PlayspaceMoverLocked", Live;
    direct_connect_locked: bool = false => "DirectConnectLocked", Live;
    cilbox_locked: bool = false => "CilboxLocked", Live;
    images_locked: bool = false => "ImagesLocked", Live;
    gifs_locked: bool = false => "GifsLocked", Live;
    locomotion_policy_fields: u8 = 0 => "LocomotionPolicyFields", Live;
    locomotion_policy_jump_height: f32 = 1.0 => "LocomotionPolicyJumpHeight", Live;
    locomotion_policy_walk_speed: f32 = 2.5 => "LocomotionPolicyWalkSpeed", Live;
    locomotion_policy_run_speed: f32 = 4.0 => "LocomotionPolicyRunSpeed", Live;
    locomotion_policy_gravity: f32 = -9.81 => "LocomotionPolicyGravity", Live;
    locomotion_policy_mode: u8 = 0 => "LocomotionPolicyMode", Live;
    end_effector_ik_disabled: bool = false => "EndEffectorIKDisabled" | "EndEffectorIkDisabled", Live;
    text_chat_locked: bool = false => "TextChatLocked", Live;
    voice_chat_locked: bool = false => "VoiceChatLocked", Live;
    media_player_locked: bool = false => "MediaPlayerLocked", Live;
    camera_capture_locked: bool = false => "CameraCaptureLocked", Live;
    prop_grabbing_locked: bool = false => "PropGrabbingLocked", Live;
    safe_display_names_forced: bool = false => "SafeDisplayNamesForced", Live;
    content_removal_locked: bool = false => "ContentRemovalLocked", Live;
    external_links_locked: bool = false => "ExternalLinksLocked", Live;
    storage_enabled: bool = true => "StorageEnabled", StartupOnly;
    storage_backend: String = "file".to_owned() => "StorageBackend", StartupOnly;
    storage_max_bytes_per_player: i32 = 16_384 => "StorageMaxBytesPerPlayer", Live;
    storage_max_total_megabytes: i32 = 256 => "StorageMaxTotalMegabytes", Live;
    storage_connection_string: String = String::new() => "StorageConnectionString", StartupOnly;
    storage_sql_table: String = "basis_storage".to_owned() => "StorageSqlTable", StartupOnly;
    api_enabled: bool = false => "ApiEnabled", StartupOnly;
    api_host: String = "localhost".to_string() => "ApiHost", StartupOnly;
    api_port: u16 = 10667 => "ApiPort", StartupOnly;
    api_key: String = String::new() => "ApiKey", StartupOnly;
}

impl ServerConfig {
    pub const CURRENT_CONFIG_VERSION: i32 = 17;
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

    pub fn validate_transport(&self) -> Result<()> {
        anyhow::ensure!(self.ping_interval > 0, "PingInterval must be positive");
        anyhow::ensure!(
            self.disconnect_timeout > 0,
            "DisconnectTimeout must be positive"
        );
        // A window ACK occupies 21 bytes. The C# receive pool tops out at 1432.
        anyhow::ensure!(
            self.mtu_override == 0 || (21..=1432).contains(&self.mtu_override),
            "MtuOverride must be zero (automatic) or between 21 and 1432 bytes"
        );
        // Storage values may be 65,535 bytes and the successful GET reply adds a
        // 14-byte protocol envelope. Reliable fragmentation reserves ten bytes
        // per fragment and the receiver accepts at most 128 fragments.
        const MAX_STORAGE_GET_REPLY: usize = 65_535 + 14;
        const RELIABLE_FRAGMENT_HEADER: usize = 10;
        const MAX_RELIABLE_FRAGMENTS: usize = 128;
        if self.storage_enabled && self.mtu_override != 0 {
            let mtu = self.mtu_override as usize;
            anyhow::ensure!(
                (mtu - RELIABLE_FRAGMENT_HEADER) * MAX_RELIABLE_FRAGMENTS >= MAX_STORAGE_GET_REPLY,
                "MtuOverride is too small for maximum-size storage replies; use at least {} bytes or disable StorageEnabled",
                MAX_STORAGE_GET_REPLY.div_ceil(MAX_RELIABLE_FRAGMENTS) + RELIABLE_FRAGMENT_HEADER
            );
        }
        Ok(())
    }

    /// Validate settings that must be supported before startup can proceed.
    pub fn validate_startup(&self) -> Result<()> {
        self.validate_auth()?;
        self.validate_transport()?;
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
        self.apply_overrides(&read_env);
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

    pub fn set_live_field(&mut self, name: &str, value: &str) -> Result<()> {
        match Self::live_edit_policy(name) {
            None => anyhow::bail!("unknown config field {name}"),
            Some(LiveEditPolicy::StartupOnly) => anyhow::bail!(
                "{name} requires a server restart; edit the server XML configuration and restart"
            ),
            Some(LiveEditPolicy::Live | LiveEditPolicy::RestartToApply) => {}
        }
        let mut proposed = self.clone();
        proposed.set_field(name, value)?;
        proposed.validate_startup()?;
        *self = proposed;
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
mod tests;
