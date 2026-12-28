use anyhow::Result;
use std::path::PathBuf;

/// Options accepted by the headless client runtime. Enable the optional
/// `clap` feature to parse the same options directly from a command line.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "clap", derive(clap::Parser))]
#[cfg_attr(
    feature = "clap",
    command(
        name = "basis-rust-client",
        author,
        version,
        about = "Basis LiteNetLib-compatible Rust headless client"
    )
)]
pub struct ClientOptions {
    #[cfg_attr(feature = "clap", arg(long, default_value_os_t = Self::default().config))]
    pub config: PathBuf,
    /// Reject malformed XML and invalid supplied scalar fields instead of using defaults.
    #[cfg_attr(feature = "clap", arg(long))]
    pub strict_config: bool,
    #[cfg_attr(feature = "clap", arg(long))]
    pub ip: Option<String>,
    #[cfg_attr(feature = "clap", arg(long))]
    pub port: Option<u16>,
    #[cfg_attr(feature = "clap", arg(long))]
    pub clients: Option<usize>,
    #[cfg_attr(feature = "clap", arg(long))]
    pub no_reconnect: bool,
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().reconnect_min_secs))]
    pub reconnect_min_secs: u64,
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().reconnect_max_secs))]
    pub reconnect_max_secs: u64,
    #[cfg_attr(feature = "clap", arg(long))]
    pub no_movement: bool,
    /// Bytes per synthetic AdditionalAvatarData item; 0 disables it.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().additional_avatar_bytes))]
    pub additional_avatar_bytes: u8,
    /// Bytes per synthetic prop/scene script payload (24..=1024); 0 disables it.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().scene_data_bytes))]
    pub scene_data_bytes: usize,
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().scene_data_interval_ms, value_parser = clap::value_parser!(u64).range(1..)))]
    pub scene_data_interval_ms: u64,
    /// Send scene scripts over ReliableOrdered instead of Unreliable.
    #[cfg_attr(feature = "clap", arg(long))]
    pub scene_data_reliable: bool,
    /// Send exact 16 KiB persistence values and verify each with a readback.
    #[cfg_attr(feature = "clap", arg(long, num_args = 0..=1, default_missing_value = "true"))]
    pub persistence_upload: Option<bool>,
    /// Nominal seconds between uploads per client; initial phases are staggered.
    #[cfg_attr(feature = "clap", arg(long, value_parser = clap::value_parser!(u64).range(1..=86400)))]
    pub persistence_interval_secs: Option<u64>,
    #[cfg_attr(feature = "clap", arg(long))]
    pub observe_persistence_csv: Option<PathBuf>,
    #[cfg_attr(feature = "clap", arg(long))]
    pub observe_persistence_start_file: Option<PathBuf>,
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().observe_persistence_window_secs, value_parser = clap::value_parser!(u64).range(1..=86400)))]
    pub observe_persistence_window_secs: u64,
    /// Write scene throughput, integrity, coverage, and latency metrics at shutdown.
    #[cfg_attr(feature = "clap", arg(long))]
    pub observe_scene_csv: Option<PathBuf>,
    /// Begin scene sends when this marker file exists.
    #[cfg_attr(feature = "clap", arg(long))]
    pub scene_start_file: Option<PathBuf>,
    /// Use synchronized worker batches instead of the default per-client randomized cadence.
    #[cfg_attr(feature = "clap", arg(long))]
    pub sync_batching: bool,
    /// Simulate Unity's frame-quantized avatar tick, keyframes, deltas, and idle policy.
    /// Requires server metadata from an explicitly configured, colocated server workload.
    #[cfg_attr(feature = "clap", arg(long))]
    pub unity_avatar_policy: bool,
    /// Simulated Unity frame rate used by --unity-avatar-policy.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().unity_frame_rate, value_parser = clap::value_parser!(u32).range(1..)))]
    pub unity_frame_rate: u32,
    /// Synthetic hips-yaw animation amplitude for the opt-in Unity policy workload.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().unity_pose_amplitude_degrees))]
    pub unity_pose_amplitude_degrees: f32,
    /// Base interval between avatar movement sends in the synthetic Rust load mode.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().movement_interval_ms, value_parser = clap::value_parser!(u64).range(1..)))]
    pub movement_interval_ms: u64,
    /// Interleave 20 ms and 50 ms senders with the base cadence (one each per 20 clients).
    #[cfg_attr(feature = "clap", arg(long, conflicts_with_all = ["sync_batching", "unity_avatar_policy"]))]
    pub mixed_avatar_cadence: bool,
    /// Maximum movement interval jitter in percent when randomized cadence is active.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().movement_jitter_percent))]
    pub movement_jitter_percent: u8,
    /// Maximum voice packet timing jitter in percent when randomized cadence is active.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().voice_jitter_percent))]
    pub voice_jitter_percent: u8,
    #[cfg_attr(feature = "clap", arg(long))]
    pub duration_secs: Option<u64>,
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().connect_batch_size))]
    pub connect_batch_size: usize,
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().connect_batch_delay_ms))]
    pub connect_batch_delay_ms: u64,
    /// Number of clients to disconnect at a time during graceful shutdown.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().quit_batch_size))]
    pub quit_batch_size: usize,
    /// Delay between graceful shutdown disconnect batches.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().quit_batch_delay_ms))]
    pub quit_batch_delay_ms: u64,
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().connect_timeout_ms))]
    pub connect_timeout_ms: u64,
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().spawn_group_size))]
    pub spawn_group_size: usize,
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().spawn_group_spacing))]
    pub spawn_group_spacing: f32,
    /// Use exact group centers instead of random ±0.25-unit spawn offsets.
    #[cfg_attr(feature = "clap", arg(long))]
    pub fixed_spawn_positions: bool,
    /// Place every client at the origin and hold its position there for the full run.
    /// This is a dense colocated workload; it disables the per-send random positional walk.
    #[cfg_attr(feature = "clap", arg(long))]
    pub no_spread: bool,
    #[cfg_attr(feature = "clap", arg(long))]
    pub voice: bool,
    #[cfg_attr(feature = "clap", arg(long))]
    pub voice_audio_folder: Option<PathBuf>,
    #[cfg_attr(feature = "clap", arg(long))]
    pub voice_speaker_percent: Option<u8>,
    #[cfg_attr(feature = "clap", arg(long))]
    pub voice_hearing_distance: Option<f32>,
    #[cfg_attr(feature = "clap", arg(long))]
    pub voice_frame_duration_ms: Option<u64>,
    #[cfg_attr(feature = "clap", arg(long))]
    pub no_voice_reencode: bool,
    /// Enable applied-avatar metrics with failover among the first three clients; write at shutdown.
    #[cfg_attr(feature = "clap", arg(long))]
    pub observe_avatar_csv: Option<PathBuf>,
    /// Radius around the observing client's current position used to select nearby senders.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().avatar_observe_radius))]
    pub avatar_observe_radius: f32,
    /// Expected number of nearby senders, used to report senders never observed.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().avatar_observe_expected_peers))]
    pub avatar_observe_expected_peers: usize,
    /// Begin collecting observer cadence after this file appears; used to align with load readiness.
    #[cfg_attr(feature = "clap", arg(long))]
    pub observe_avatar_start_file: Option<PathBuf>,
    /// Length of the applied-avatar observation window.
    #[cfg_attr(feature = "clap", arg(long, default_value_t = Self::default().observe_avatar_window_secs))]
    pub observe_avatar_window_secs: u64,
}

impl ClientOptions {
    /// Check runtime invariants for both the command line and library callers.
    /// This does not load the config file or start any workers.
    pub fn validate(&self) -> Result<()> {
        anyhow::ensure!(
            !self.mixed_avatar_cadence || !(self.sync_batching || self.unity_avatar_policy),
            "--mixed-avatar-cadence conflicts with --sync-batching and --unity-avatar-policy"
        );
        anyhow::ensure!(
            self.unity_frame_rate > 0,
            "Unity frame rate must be positive"
        );
        anyhow::ensure!(
            self.movement_interval_ms > 0,
            "movement interval must be positive"
        );
        anyhow::ensure!(
            !self.unity_avatar_policy || self.no_spread || self.fixed_spawn_positions,
            "--unity-avatar-policy requires --no-spread or --fixed-spawn-positions"
        );
        anyhow::ensure!(
            self.scene_data_bytes == 0 || (24..=1024).contains(&self.scene_data_bytes),
            "scene data bytes must be 0 or 24..=1024"
        );
        anyhow::ensure!(
            self.scene_data_interval_ms > 0,
            "scene interval must be positive"
        );
        anyhow::ensure!(
            self.persistence_interval_secs
                .is_none_or(|seconds| (1..=86400).contains(&seconds)),
            "persistence interval must be 1..=86400 seconds"
        );
        anyhow::ensure!(
            (1..=86400).contains(&self.observe_persistence_window_secs),
            "persistence observation window must be 1..=86400 seconds"
        );
        Ok(())
    }
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            config: PathBuf::from("Config.xml"),
            strict_config: false,
            ip: None,
            port: None,
            clients: None,
            no_reconnect: false,
            reconnect_min_secs: 60,
            reconnect_max_secs: 1200,
            no_movement: false,
            additional_avatar_bytes: 0,
            scene_data_bytes: 0,
            scene_data_interval_ms: 50,
            scene_data_reliable: false,
            persistence_upload: None,
            persistence_interval_secs: None,
            observe_persistence_csv: None,
            observe_persistence_start_file: None,
            observe_persistence_window_secs: 60,
            observe_scene_csv: None,
            scene_start_file: None,
            sync_batching: false,
            unity_avatar_policy: false,
            unity_frame_rate: 60,
            unity_pose_amplitude_degrees: 20.0,
            movement_interval_ms: 90,
            mixed_avatar_cadence: false,
            movement_jitter_percent: 10,
            voice_jitter_percent: 5,
            duration_secs: None,
            connect_batch_size: 100,
            connect_batch_delay_ms: 250,
            quit_batch_size: 100,
            quit_batch_delay_ms: 250,
            connect_timeout_ms: 5000,
            spawn_group_size: 0,
            spawn_group_spacing: 1000.0,
            fixed_spawn_positions: false,
            no_spread: false,
            voice: false,
            voice_audio_folder: None,
            voice_speaker_percent: None,
            voice_hearing_distance: None,
            voice_frame_duration_ms: None,
            no_voice_reencode: false,
            observe_avatar_csv: None,
            avatar_observe_radius: 40.0,
            avatar_observe_expected_peers: 9,
            observe_avatar_start_file: None,
            observe_avatar_window_secs: 60,
        }
    }
}

#[cfg(all(test, feature = "clap"))]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn cli_defaults_match_core_options() {
        assert!(
            ClientOptions::try_parse_from(["client", "--strict-config"])
                .unwrap()
                .strict_config
        );
        let parsed = ClientOptions::try_parse_from(["basis-rust-client"]).unwrap();
        assert_eq!(parsed, ClientOptions::default());
        parsed.validate().unwrap();
    }

    #[test]
    fn persistence_is_opt_in_and_can_override_xml_in_both_directions() {
        let enabled = ClientOptions::try_parse_from([
            "client",
            "--persistence-upload",
            "--persistence-interval-secs",
            "10",
        ])
        .unwrap();
        assert_eq!(enabled.persistence_upload, Some(true));
        assert_eq!(enabled.persistence_interval_secs, Some(10));
        let disabled =
            ClientOptions::try_parse_from(["client", "--persistence-upload=false"]).unwrap();
        assert_eq!(disabled.persistence_upload, Some(false));
        assert!(
            ClientOptions::try_parse_from(["client", "--persistence-interval-secs", "0"]).is_err()
        );
    }

    #[test]
    fn mixed_avatar_cadence_uses_only_the_per_client_scheduler() {
        let options = ClientOptions::try_parse_from(["client", "--mixed-avatar-cadence"]).unwrap();
        assert!(options.mixed_avatar_cadence);
        for flag in ["--sync-batching", "--unity-avatar-policy"] {
            assert!(
                ClientOptions::try_parse_from(["client", "--mixed-avatar-cadence", flag]).is_err()
            );
        }
    }

    #[test]
    fn matched_silent_control_keeps_explicit_zero_percent() {
        let options =
            ClientOptions::try_parse_from(["client", "--voice", "--voice-speaker-percent", "0"])
                .unwrap();
        assert_eq!(options.voice_speaker_percent, Some(0));
        assert!(options.voice);
    }

    #[test]
    fn randomized_cadence_is_default_and_sync_batching_is_opt_in() {
        let defaults = ClientOptions::try_parse_from(["basis-rust-client"]).unwrap();
        assert!(!defaults.sync_batching);
        assert!(!defaults.unity_avatar_policy);
        assert_eq!(defaults.unity_frame_rate, 60);
        assert_eq!(defaults.unity_pose_amplitude_degrees, 20.0);
        assert_eq!(defaults.movement_interval_ms, 90);
        assert_eq!(defaults.movement_jitter_percent, 10);
        assert_eq!(defaults.voice_jitter_percent, 5);

        let synchronized =
            ClientOptions::try_parse_from(["basis-rust-client", "--sync-batching"]).unwrap();
        assert!(synchronized.sync_batching);

        let dense = ClientOptions::try_parse_from([
            "basis-rust-client",
            "--movement-interval-ms",
            "20",
            "--movement-jitter-percent",
            "0",
            "--sync-batching",
            "--no-spread",
            "--unity-avatar-policy",
            "--unity-frame-rate",
            "60",
        ])
        .unwrap();
        assert_eq!(dense.movement_interval_ms, 20);
        assert_eq!(dense.movement_jitter_percent, 0);
        assert!(dense.sync_batching);
        assert!(dense.no_spread);
        assert!(dense.unity_avatar_policy);
        assert_eq!(dense.unity_frame_rate, 60);
    }
}
