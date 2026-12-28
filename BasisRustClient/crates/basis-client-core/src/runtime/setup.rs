use super::ClientRun;
use crate::config::{
    resolve_relative_to_config, sanitize_voice_distance, sanitize_voice_frame_duration, Config,
};
use crate::image_benchmark::{ImageBenchmarkOptions, ImageBenchmarkSession};
use crate::observer::AvatarObserver;
use crate::observer_session::{reset_observer_id, ObserverSession};
use crate::shutdown::Shutdown;
use crate::simulation::{CadenceOptions, SpawnLayout};
use crate::transport::{ConnectOptions, MaintenanceOptions};
use crate::{ClientOptions, EnvSettings};
use anyhow::Result;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Notify};
use tracing::info;

impl ClientRun {
    pub(super) fn prepare(
        args: ClientOptions,
        settings: EnvSettings,
        shutdown: Shutdown,
        image_options: Option<ImageBenchmarkOptions>,
    ) -> Result<Self> {
        let mut config = Config::load_or_create(&args.config, args.strict_config)?;
        apply_overrides(&mut config, &args);
        config.client_settings = settings.clients.clone();
        let image_options = match image_options {
            Some(standalone) => Some(standalone),
            None => mixed_image_options(&args.config, &config, &settings)?,
        };
        configure_sessions(&mut config, &args);
        config.image_benchmark = image_options.map(ImageBenchmarkSession::new).transpose()?;
        if let (Some(_), Some(path)) = (&config.observer_session, &settings.observer_file) {
            reset_observer_id(path, &args.config)?;
        }

        Ok(Self {
            clients: Arc::new(Mutex::new(Vec::with_capacity(config.client_count))),
            connect: ConnectOptions {
                batch_size: args.connect_batch_size.max(1),
                batch_delay: Duration::from_millis(args.connect_batch_delay_ms),
                timeout: Duration::from_millis(args.connect_timeout_ms),
                shared_maintenance: settings.shared_maintenance,
            },
            maintenance: MaintenanceOptions {
                shared: settings.shared_maintenance,
                refresh: Arc::new(Notify::new()),
            },
            cadence: CadenceOptions::from(&args),
            spawn_layout: spawn_layout(&args),
            args,
            config,
            settings,
            shutdown,
        })
    }
}

fn apply_overrides(config: &mut Config, args: &ClientOptions) {
    config.additional_avatar_bytes = args.additional_avatar_bytes;
    if let Some(enabled) = args.persistence_upload {
        config.persistence_upload_enabled = enabled;
    }
    if let Some(interval) = args.persistence_interval_secs {
        config.persistence_upload_interval_seconds = interval;
    }
    if let Some(ip) = &args.ip {
        config.ip.clone_from(ip);
    }
    if let Some(port) = args.port {
        config.port = port;
    }
    if let Some(clients) = args.clients {
        config.client_count = clients;
    }
    if args.voice {
        config.voice_enabled = true;
    }
    if let Some(folder) = &args.voice_audio_folder {
        config.voice_audio_folder = folder.to_string_lossy().to_string();
    } else {
        config.voice_audio_folder =
            resolve_relative_to_config(&args.config, &config.voice_audio_folder);
    }
    if let Some(percent) = args.voice_speaker_percent {
        config.voice_speaker_percent = percent.min(100);
    }
    if let Some(distance) = args.voice_hearing_distance {
        config.voice_hearing_distance = sanitize_voice_distance(distance);
    }
    if let Some(frame_duration) = args.voice_frame_duration_ms {
        config.voice_frame_duration_ms = sanitize_voice_frame_duration(frame_duration);
    }
    config.observe_avatar_csv = args.observe_avatar_csv.clone();
    config.avatar_observe_radius = if args.avatar_observe_radius.is_finite() {
        args.avatar_observe_radius.max(0.0)
    } else {
        40.0
    };
    config.avatar_observe_expected_peers = args.avatar_observe_expected_peers;
    config.observe_avatar_start_file = args.observe_avatar_start_file.clone();
    config.observe_avatar_window = Duration::from_secs(args.observe_avatar_window_secs.max(1));
}

fn configure_sessions(config: &mut Config, args: &ClientOptions) {
    config.persistence_session =
        (config.persistence_upload_enabled || args.observe_persistence_csv.is_some()).then(|| {
            Arc::new(crate::persistence::PersistenceSession::new(
                config.persistence_upload_enabled,
                Duration::from_secs(config.persistence_upload_interval_seconds),
                args.observe_persistence_start_file.clone(),
                args.observe_persistence_csv
                    .as_ref()
                    .map(|_| Duration::from_secs(args.observe_persistence_window_secs)),
            ))
        });

    if config.persistence_upload_enabled {
        info!("persistence uploads enabled: 16384-byte values every {}s/client; requires verified DID, basis.storage.use, and at least 16404 bytes of player quota", config.persistence_upload_interval_seconds);
    }
    config.scene_session = (args.scene_data_bytes > 0).then(|| {
        Arc::new(crate::scene::SceneSession::new(
            args.scene_data_bytes,
            args.scene_start_file.clone(),
            config.client_count,
        ))
    });
    config.observer_session = config.observe_avatar_csv.as_ref().map(|_| {
        let mut observer = AvatarObserver::new(
            config.avatar_observe_radius,
            config.avatar_observe_expected_peers,
            config.observe_avatar_start_file.clone(),
            config.observe_avatar_window,
        );
        if !args.unity_avatar_policy && !args.no_spread && !args.no_movement {
            observer.motion = Some(Default::default());
        }
        Arc::new(ObserverSession::new(observer))
    });
}

fn spawn_layout(args: &ClientOptions) -> SpawnLayout {
    info!(
        "avatar movement cadence: {} ms, jitter {}%, scheduling {}; positional drift {}",
        args.movement_interval_ms,
        args.movement_jitter_percent,
        if args.sync_batching {
            "worker-synchronized"
        } else {
            "per-client randomized"
        },
        if args.no_spread {
            "disabled"
        } else {
            "enabled"
        },
    );
    if args.unity_avatar_policy {
        info!(
            "Unity avatar policy enabled: {} FPS frame gate; interval/deltas from server metadata; colocated synthetic yaw trace",
            args.unity_frame_rate
        );
    }

    let spawn_layout = SpawnLayout::new(args.spawn_group_size, args.spawn_group_spacing)
        .with_no_spread(args.no_spread)
        .with_fixed_positions(args.fixed_spawn_positions);
    if args.no_spread {
        info!("no-spread mode enabled: all client positions remain at the origin");
    }
    if args.spawn_group_size > 0 {
        info!(
            "spawning clients in groups of {} spaced {:.1} units apart; fixed centers={}",
            args.spawn_group_size, args.spawn_group_spacing, args.fixed_spawn_positions
        );
    }

    spawn_layout
}

fn mixed_image_options(
    config_path: &std::path::Path,
    config: &Config,
    settings: &EnvSettings,
) -> Result<Option<ImageBenchmarkOptions>> {
    let Some(dir) = &settings.mixed_image_dir else {
        return Ok(None);
    };
    anyhow::ensure!(
        config.client_count >= 8,
        "mixed image benchmark needs at least eight clients"
    );
    Ok(Some(ImageBenchmarkOptions {
        config_path: config_path.to_owned(),
        ip: config.ip.clone(),
        port: config.port,
        image_path: settings
            .mixed_image_fixture
            .clone()
            .unwrap_or_else(|| dir.join("fixture.jpg")),
        output_path: dir.join("image.jsonl"),
        live_start_file: dir.join("observe-start.marker"),
        cache_start_file: dir.join("cache-start.marker"),
        clients: 8,
        sharers: 3,
        cache_recipients: 3,
        egress_megabits_per_second: 2,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_overrides_keep_silent_voice_and_disable_configured_uploads() {
        let mut config = Config {
            persistence_upload_enabled: true,
            voice_enabled: true,
            voice_speaker_percent: 90,
            ..Config::default()
        };
        let args = ClientOptions {
            config: std::path::Path::new("example").join("Config.xml"),
            ip: Some("localhost".to_string()),
            port: Some(1234),
            clients: Some(42),
            voice_speaker_percent: Some(0),
            persistence_upload: Some(false),
            avatar_observe_radius: f32::NAN,
            observe_avatar_window_secs: 0,
            ..ClientOptions::default()
        };
        apply_overrides(&mut config, &args);
        configure_sessions(&mut config, &args);
        assert_eq!(config.ip, "localhost");
        assert_eq!(config.port, 1234);
        assert_eq!(config.client_count, 42);
        assert!(config.voice_enabled);
        assert_eq!(config.voice_speaker_percent, 0);
        assert_eq!(
            config.voice_audio_folder,
            std::path::Path::new("example")
                .join("audio")
                .to_string_lossy()
        );
        assert!(!config.persistence_upload_enabled);
        assert!(config.persistence_session.is_none());
        assert!(config.observer_session.is_none());
        assert_eq!(config.avatar_observe_radius, 40.0);
        assert_eq!(config.observe_avatar_window, Duration::from_secs(1));
    }

    #[test]
    fn only_an_observing_run_clears_a_stale_id_before_connecting() {
        let dir = tempfile::tempdir().unwrap();
        let id = dir.path().join("observer.id");
        std::fs::write(&id, "65535").unwrap();
        for observing in [false, true] {
            let mut settings = EnvSettings::read(|_| None, 1);
            settings.observer_file = Some(id.clone());
            let args = ClientOptions {
                config: dir.path().join("Config.xml"),
                observe_avatar_csv: observing.then(|| dir.path().join("avatar.csv")),
                ..ClientOptions::default()
            };
            ClientRun::prepare(args, settings, Shutdown::new(), None).unwrap();
            assert_eq!(id.exists(), !observing);
        }
    }

    #[test]
    fn observer_output_cannot_remove_the_config_or_an_unrelated_file() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("Config.xml");
        Config::load_or_create(&config, false).unwrap();
        let original = std::fs::read(&config).unwrap();
        let other = dir.path().join("notes");
        std::fs::write(&other, b"notes").unwrap();
        let nested = dir.path().join("nested");
        std::fs::create_dir(&nested).unwrap();
        for path in [config.clone(), nested.join("../Config.xml"), other.clone()] {
            let mut settings = EnvSettings::read(|_| None, 1);
            settings.observer_file = Some(path);
            let args = ClientOptions {
                config: config.clone(),
                observe_avatar_csv: Some(dir.path().join("avatar.csv")),
                ..ClientOptions::default()
            };
            let result = ClientRun::prepare(args, settings, Shutdown::new(), None);
            assert_eq!(std::fs::read(&config).unwrap(), original);
            assert_eq!(std::fs::read(&other).unwrap(), b"notes");
            assert!(result.is_err());
        }
    }

    #[test]
    fn observation_can_be_enabled_without_enabling_uploads_or_voice() {
        let mut config = Config::default();
        let args = ClientOptions {
            observe_avatar_csv: Some("avatar.csv".into()),
            observe_persistence_csv: Some("storage.csv".into()),
            persistence_upload: Some(false),
            voice_audio_folder: Some("override".into()),
            ..ClientOptions::default()
        };
        apply_overrides(&mut config, &args);
        configure_sessions(&mut config, &args);
        assert!(!config.persistence_upload_enabled);
        assert!(config.persistence_session.is_some());
        assert!(config.observer_session.is_some());
        assert!(!config.voice_enabled);
        assert_eq!(config.voice_audio_folder, "override");
    }
}
