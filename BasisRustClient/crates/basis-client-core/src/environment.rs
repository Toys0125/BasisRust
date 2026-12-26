//! Snapshot the client environment once, before starting the population.
//! In particular, replacements must share the run's diagnostic window.
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::{atomic::AtomicBool, Arc};

/// Runtime settings read from the process environment. Each run gets its own
/// snapshot, including the worker count used to build the CLI's Tokio runtime.
#[derive(Debug)]
pub struct EnvSettings {
    tokio_workers: usize,
    pub(crate) shared_maintenance: bool,
    pub(crate) receive: ReceiveOptions,
    pub(crate) clients: ClientSettings,
    pub(crate) observer_file: Option<PathBuf>,
    pub(crate) voice_csv: Option<PathBuf>,
    pub(crate) mixed_image_dir: Option<PathBuf>,
    pub(crate) mixed_image_fixture: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ReceiveOptions {
    pub(crate) shared: bool,
    #[cfg(target_os = "linux")]
    pub(crate) workers: usize,
    #[cfg(target_os = "linux")]
    pub(crate) profile_packet_mix: bool,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct ClientSettings {
    pub(crate) disable_v55_fallback: bool,
    pub(crate) disable_sink_filter: bool,
    pub(crate) avatar_diagnostics: bool,
    pub(crate) voice_window: Option<Arc<AtomicBool>>,
}

impl EnvSettings {
    pub fn from_env() -> Self {
        Self::read(|name| std::env::var_os(name), num_cpus::get())
    }

    pub fn tokio_workers(&self) -> usize {
        self.tokio_workers
    }

    pub(crate) fn read(get: impl Fn(&str) -> Option<OsString>, cpus: usize) -> Self {
        let text = |name| get(name).and_then(|value| value.into_string().ok());
        let workers = |name, default, max| {
            text(name)
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(default)
                .clamp(1, max)
        };
        // Shared workers historically accept every value except these four.
        // Keep the narrower opt-in and opt-out spellings of the other switches.
        let shared = |name, default| {
            text(name)
                .map(|value| !matches!(value.as_str(), "0" | "false" | "False" | "FALSE"))
                .unwrap_or(default)
        };
        let voice_csv = get("BASIS_VOICE_DIAGNOSTIC_CSV").map(PathBuf::from);
        Self {
            tokio_workers: workers(
                "BASIS_CLIENT_TOKIO_WORKERS",
                cpus.saturating_sub(1),
                cpus.max(1),
            ),
            shared_maintenance: shared("BASIS_CLIENT_SHARED_MAINTENANCE", true),
            receive: ReceiveOptions {
                shared: shared("BASIS_CLIENT_SHARED_RECEIVE", cfg!(target_os = "linux")),
                #[cfg(target_os = "linux")]
                workers: workers("BASIS_CLIENT_SHARED_RX_WORKERS", 1, 16),
                #[cfg(target_os = "linux")]
                profile_packet_mix: shared("BASIS_CLIENT_PROFILE_RX_MIX", false),
            },
            clients: ClientSettings {
                // A version rejection is unauthenticated. Hosts requiring v56
                // can disable the v55 compatibility retry for the entire run.
                disable_v55_fallback: text("BASIS_CLIENT_DISABLE_V55_FALLBACK")
                    .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true")),
                disable_sink_filter: text("BASIS_CLIENT_LOAD_SINK_FILTER")
                    .is_some_and(|v| v == "0" || v.eq_ignore_ascii_case("false")),
                avatar_diagnostics: text("BASIS_AVATAR_DIAGNOSTICS").is_some_and(|v| {
                    matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on")
                }),
                voice_window: voice_csv.as_ref().map(|_| Arc::new(AtomicBool::new(false))),
            },
            observer_file: get("BASIS_AVATAR_DIAGNOSTIC_OBSERVER_FILE").map(PathBuf::from),
            voice_csv,
            mixed_image_dir: get("BASIS_MIXED_IMAGE_DIR").map(PathBuf::from),
            mixed_image_fixture: get("BASIS_MIXED_IMAGE_FIXTURE").map(PathBuf::from),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_do_not_allocate_diagnostics_or_disable_v55() {
        let env = EnvSettings::read(|_| None, 8);
        assert_eq!(env.tokio_workers(), 7);
        assert_eq!(EnvSettings::read(|_| None, 1).tokio_workers(), 1);
        assert!(env.shared_maintenance);
        assert_eq!(env.receive.shared, cfg!(target_os = "linux"));
        assert!(!env.clients.disable_v55_fallback);
        assert!(!env.clients.disable_sink_filter);
        assert!(!env.clients.avatar_diagnostics);
        assert!(env.clients.voice_window.is_none());
        assert!(env.voice_csv.is_none() && env.observer_file.is_none());
        assert!(env.mixed_image_dir.is_none());
    }

    #[test]
    fn switches_keep_individual_spelling_rules_and_worker_bounds() {
        let env = EnvSettings::read(
            |key| {
                Some(
                    match key {
                        "BASIS_CLIENT_TOKIO_WORKERS" | "BASIS_CLIENT_SHARED_RX_WORKERS" => "123",
                        "BASIS_CLIENT_SHARED_MAINTENANCE" => "False",
                        "BASIS_CLIENT_SHARED_RECEIVE" => "fAlSe",
                        "BASIS_CLIENT_DISABLE_V55_FALLBACK" => "TrUe",
                        "BASIS_CLIENT_LOAD_SINK_FILTER" => "faLSe",
                        "BASIS_AVATAR_DIAGNOSTICS" => "yEs",
                        "BASIS_CLIENT_PROFILE_RX_MIX" => "on",
                        _ => return None,
                    }
                    .into(),
                )
            },
            8,
        );
        assert_eq!(env.tokio_workers(), 8);
        assert!(!env.shared_maintenance && env.receive.shared);
        assert!(env.clients.disable_v55_fallback);
        assert!(env.clients.disable_sink_filter);
        assert!(env.clients.avatar_diagnostics);
        #[cfg(target_os = "linux")]
        {
            assert_eq!(env.receive.workers, 16);
            assert!(env.receive.profile_packet_mix);
        }
        let off = EnvSettings::read(|_| Some("0".into()), 2);
        assert_eq!(off.tokio_workers(), 1);
        assert!(!off.clients.avatar_diagnostics && !off.clients.disable_v55_fallback);
        assert!(!off.receive.shared && !off.shared_maintenance);
        assert!(off.clients.disable_sink_filter);
    }

    #[test]
    fn observer_file_is_independent_and_silent_controls_do_not_enable_voice() {
        let env = EnvSettings::read(
            |key| match key {
                "BASIS_AVATAR_DIAGNOSTICS" => Some("false".into()),
                "BASIS_AVATAR_DIAGNOSTIC_OBSERVER_FILE" => Some("nested/observer.id".into()),
                "BASIS_CLIENT_TOKIO_WORKERS" => Some("invalid".into()),
                _ => None,
            },
            4,
        );
        assert_eq!(env.tokio_workers(), 3);
        assert!(!env.clients.avatar_diagnostics);
        assert_eq!(env.observer_file, Some(PathBuf::from("nested/observer.id")));
        assert!(env.clients.voice_window.is_none());
    }

    #[tokio::test]
    async fn missing_markers_do_not_block_shutdown_or_start_capture() {
        use crate::{ClientOptions, ConsoleCommand};
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path();
        let marker = output.join("missing-marker");
        let env = EnvSettings::read(
            |key| match key {
                "BASIS_AVATAR_DIAGNOSTICS" => Some("true".into()),
                "BASIS_AVATAR_DIAGNOSTIC_OBSERVER_FILE" => Some(output.join("observer.id").into()),
                "BASIS_VOICE_DIAGNOSTIC_CSV" => Some(output.join("voice.csv").into()),
                _ => None,
            },
            1,
        );
        let args = ClientOptions {
            config: output.join("config.xml"),
            clients: Some(0),
            no_reconnect: true,
            no_movement: true,
            scene_data_bytes: 32,
            scene_data_interval_ms: 60_000,
            scene_start_file: Some(marker.clone()),
            observe_scene_csv: Some(output.join("scene.csv")),
            observe_persistence_start_file: Some(marker.clone()),
            observe_persistence_csv: Some(output.join("persistence.csv")),
            observe_avatar_start_file: Some(marker),
            observe_avatar_csv: Some(output.join("avatar.csv")),
            ..ClientOptions::default()
        };
        let run = env.run(args, || {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(async move {
                tokio::task::yield_now().await;
                tx.send(ConsoleCommand::Quit {
                    batch_size: None,
                    delay_ms: None,
                })
                .unwrap();
            });
            rx
        });
        tokio::time::timeout(Duration::from_secs(2), run)
            .await
            .unwrap()
            .unwrap();
        for file in ["scene.csv", "persistence.csv", "avatar.csv"] {
            assert!(output.join(file).is_file(), "{file}");
        }
        for file in ["avatar.sender.csv", "voice.csv", "observer.id"] {
            assert!(!output.join(file).exists(), "{file}");
        }
    }
}
