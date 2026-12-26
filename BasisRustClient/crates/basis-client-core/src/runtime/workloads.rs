use super::ClientRun;
use crate::diagnostics::client_avatar_diagnostic_window;
use crate::observer_session::ObserverSession;
use crate::population::{failure_reconnect_loop, random_reconnect_loop, wait_for_full_population};
use crate::simulation::movement_workers;
use crate::voice::{voice_workers, VoiceLibrary};
use crate::voice_diagnostics;
use anyhow::{Context, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tracing::{info, warn};

#[derive(Default)]
pub(super) struct Workloads {
    recovery: Option<JoinHandle<()>>,
    churn: Option<JoinHandle<()>>,
    pub(super) voice: Option<JoinHandle<()>>,
    scene: Option<JoinHandle<()>>,
    persistence: Option<JoinHandle<()>>,
    image: Option<JoinHandle<Result<()>>>,
    observer_id: Option<JoinHandle<Result<()>>>,
    avatar_diagnostic: Option<JoinHandle<Result<()>>>,
    voice_diagnostic: Option<JoinHandle<Result<()>>>,
}

impl ClientRun {
    pub(super) async fn load_voice(&self) -> Result<Option<Arc<VoiceLibrary>>> {
        VoiceLibrary::load(
            &self.config.voice_audio_folder,
            !self.args.no_voice_reencode,
            self.config.voice_frame_duration_ms,
            &self.shutdown,
        )
        .await
        .map(|library| library.map(Arc::new))
    }

    pub(super) async fn initial_voice(&self) -> Option<Arc<VoiceLibrary>> {
        if !self.config.voice_enabled {
            return None;
        }
        info!(
            "voice simulation requested: folder={} speaker_percent={} hearing_distance={} frame_duration_ms={} ffmpeg_reencode={}",
            self.config.voice_audio_folder,
            self.config.voice_speaker_percent,
            self.config.voice_hearing_distance,
            self.config.voice_frame_duration_ms,
            !self.args.no_voice_reencode
        );
        match self.load_voice().await {
            Ok(library) => library,
            Err(err) => {
                warn!("failed to load voice audio library: {err:#}");
                None
            }
        }
    }

    pub(super) fn start_voice(&self, library: Arc<VoiceLibrary>) -> JoinHandle<()> {
        tokio::spawn(voice_workers(
            self.clients.clone(),
            self.config.clone(),
            library,
            self.shutdown.clone(),
            self.cadence,
        ))
    }

    pub(super) async fn start_workloads(&self, voice: Option<Arc<VoiceLibrary>>) -> Workloads {
        let mut tasks = Workloads {
            image: self.start_image(),
            ..Workloads::default()
        };
        if !self.args.no_reconnect && !self.shutdown.is_requested() {
            tasks.recovery = Some(tokio::spawn(failure_reconnect_loop(
                self.clients.clone(),
                self.config.clone(),
                self.shutdown.clone(),
                self.spawn_layout,
                self.connect.timeout,
                self.maintenance.clone(),
            )));
            let _ = wait_for_full_population(
                &self.clients,
                self.config.client_count,
                &self.shutdown,
                Duration::from_secs(120),
            )
            .await;
        }
        if !self.args.no_movement && !self.shutdown.is_requested() {
            movement_workers(self.clients.clone(), self.shutdown.clone(), self.cadence).await;
        }
        tasks.scene = self.config.scene_session.as_ref().map(|session| {
            tokio::spawn(crate::scene::run(
                self.clients.clone(),
                self.shutdown.clone(),
                session.clone(),
                Duration::from_millis(self.args.scene_data_interval_ms),
                self.args.scene_data_reliable,
            ))
        });
        tasks.persistence = self.config.persistence_session.as_ref().map(|session| {
            tokio::spawn(crate::persistence::run(
                self.clients.clone(),
                self.shutdown.clone(),
                session.clone(),
            ))
        });
        self.start_diagnostics(&mut tasks);
        if let Some(library) = voice.filter(|_| !self.shutdown.is_requested()) {
            info!(
            "voice simulation enabled: folder={} speaker_percent={} hearing_distance={} frame_duration_ms={} ffmpeg_reencode={}",
            self.config.voice_audio_folder,
            self.config.voice_speaker_percent,
            self.config.voice_hearing_distance,
            self.config.voice_frame_duration_ms,
            !self.args.no_voice_reencode
        );
            tasks.voice = Some(self.start_voice(library));
        }
        if !self.args.no_reconnect && !self.shutdown.is_requested() {
            tasks.churn = Some(tokio::spawn(random_reconnect_loop(
                self.clients.clone(),
                self.config.clone(),
                self.shutdown.clone(),
                self.spawn_layout,
                self.args.reconnect_min_secs,
                self.args.reconnect_max_secs,
                self.maintenance.clone(),
            )));
        }
        tasks
    }

    fn start_image(&self) -> Option<JoinHandle<Result<()>>> {
        let session = self.config.image_benchmark.clone()?;
        let clients = self.clients.clone();
        let shutdown = self.shutdown.clone();
        Some(tokio::spawn(async move {
            let result =
                crate::image_benchmark::run_workload(clients, session, shutdown.clone()).await;
            if result.is_err() {
                shutdown.request();
            }
            result
        }))
    }

    fn start_diagnostics(&self, tasks: &mut Workloads) {
        tasks.observer_id = self.config.observer_session.as_ref().and_then(|session| {
            self.settings.observer_file.clone().map(|path| {
                tokio::spawn(session.clone().publish_id(
                    self.clients.clone(),
                    path,
                    self.shutdown.clone(),
                ))
            })
        });
        tasks.avatar_diagnostic = if self.config.client_settings.avatar_diagnostics {
            match (
                self.config.observe_avatar_start_file.clone(),
                self.config.observe_avatar_csv.as_ref(),
            ) {
                (Some(marker), Some(observer_csv)) => {
                    let output = observer_csv.with_extension("sender.csv");
                    Some(tokio::spawn(client_avatar_diagnostic_window(
                        self.clients.clone(),
                        marker,
                        output,
                        self.cadence,
                        self.config.observe_avatar_window,
                        self.shutdown.clone(),
                    )))
                }
                _ => {
                    warn!("avatar diagnostics enabled without observer marker/output; sender CSV disabled");
                    None
                }
            }
        } else {
            None
        };
        tasks.voice_diagnostic = match (
            self.settings.voice_csv.clone(),
            self.config.client_settings.voice_window.clone(),
            self.config.observe_avatar_start_file.clone(),
        ) {
            (Some(output), Some(window), Some(marker)) => {
                Some(tokio::spawn(voice_diagnostics::capture_window(
                    self.clients.clone(),
                    marker,
                    output,
                    self.config.observe_avatar_window,
                    window,
                    self.shutdown.clone(),
                )))
            }
            _ => None,
        };
    }

    pub(super) fn write_avatar_csv(&self) -> Result<()> {
        if let (Some(path), Some(session)) = (
            &self.config.observe_avatar_csv,
            &self.config.observer_session,
        ) {
            write_avatar_observer_snapshot(path, session)?;
        }
        Ok(())
    }

    pub(super) fn write_scene_csv(&self) -> Result<()> {
        if let (Some(path), Some(session)) =
            (&self.args.observe_scene_csv, &self.config.scene_session)
        {
            session.write_csv(path)?;
        }
        Ok(())
    }

    fn write_persistence_csv(&self) -> Result<()> {
        if let Some(session) = &self.config.persistence_session {
            info!("persistence: {}", session.summary());
            if let Some(path) = &self.args.observe_persistence_csv {
                session.write_csv(path)?;
            }
        }
        Ok(())
    }
}

impl Workloads {
    pub(super) async fn finish(self, run: &ClientRun) -> Result<()> {
        // Wait for both slot writers before taking the final disconnect snapshot.
        for task in [self.recovery, self.churn, self.voice]
            .into_iter()
            .flatten()
        {
            if let Err(error) = task.await {
                warn!("client worker failed: {error}");
            }
        }
        finish_diagnostic(self.voice_diagnostic, "voice diagnostic window").await;
        // Evaluate all joins and writes even after an earlier failure. Return
        // the first workload/report error only after the population disconnects.
        let mut result = Ok(());
        if let Some(task) = self.scene {
            result = task.await.context("scene workload worker failed");
        }
        if let Some(task) = self.persistence {
            result = result.and(task.await.context("persistence workload worker failed"));
        }
        result = result.and(run.write_persistence_csv());
        if let Some(task) = self.image {
            let image = task
                .await
                .context("image benchmark worker failed")
                .and_then(|result| result);
            result = result.and(image);
        }
        result = result.and(run.write_scene_csv());
        finish_diagnostic(self.observer_id, "observer id publication").await;
        finish_diagnostic(self.avatar_diagnostic, "avatar sender diagnostic window").await;
        result.and(run.write_avatar_csv())
    }
}

async fn finish_diagnostic(task: Option<JoinHandle<Result<()>>>, name: &str) {
    if let Some(task) = task {
        match task.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => warn!("{name} failed: {error:#}"),
            Err(error) => warn!("{name} task failed: {error}"),
        }
    }
}

fn write_avatar_observer_snapshot(path: &std::path::Path, session: &ObserverSession) -> Result<()> {
    let snapshot = session
        .lock()
        .map(|state| state.observer.summary_and_csv(std::time::Instant::now()));
    if let Some((summary, csv)) = snapshot {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, csv)
            .with_context(|| format!("writing avatar observer CSV {}", path.display()))?;
        info!("{summary}; csv={}", path.display());
    } else {
        warn!("avatar observer measurement unavailable; no CSV written");
    }
    Ok(())
}
