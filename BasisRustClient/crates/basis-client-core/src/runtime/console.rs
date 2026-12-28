use super::{workloads::Workloads, ClientRun, ConsoleCommand};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time;
use tracing::{info, warn};

pub(super) struct QuitOptions {
    pub(super) batch_size: usize,
    pub(super) delay: Duration,
}

impl ClientRun {
    pub(super) async fn listen(
        &mut self,
        mut commands: mpsc::UnboundedReceiver<ConsoleCommand>,
        workloads: &mut Workloads,
    ) -> QuitOptions {
        let mut quit = QuitOptions {
            batch_size: self.args.quit_batch_size.max(1),
            delay: Duration::from_millis(self.args.quit_batch_delay_ms),
        };
        let duration = self.args.duration_secs;
        let deadline = async move {
            match duration {
                Some(0) => {}
                Some(seconds) => time::sleep(Duration::from_secs(seconds)).await,
                None => std::future::pending().await,
            }
        };
        let shutdown = self.shutdown.clone();
        let cancelled = shutdown.cancelled();
        tokio::pin!(deadline, cancelled);

        loop {
            // A closed channel disables just this branch for the rest of the
            // select. Headless runs still wait for the deadline or Ctrl+C.
            let command = tokio::select! {
                biased;
                _ = &mut cancelled => break,
                _ = &mut deadline => break,
                Some(command) = commands.recv() => command,
            };
            match command {
                ConsoleCommand::EnableVoice => self.enable_voice(workloads).await,
                ConsoleCommand::AddClients(count) => self.extend_population(count).await,
                ConsoleCommand::Report => self.report(),
                ConsoleCommand::Quit {
                    batch_size,
                    delay_ms,
                } => {
                    if let Some(size) = batch_size {
                        quit.batch_size = size.max(1);
                    }
                    if let Some(ms) = delay_ms {
                        quit.delay = Duration::from_millis(ms);
                    }
                    info!(
                        "shutdown requested from console (batch_size={} delay_ms={})",
                        quit.batch_size,
                        quit.delay.as_millis()
                    );
                    break;
                }
            }
        }
        quit
    }

    async fn enable_voice(&mut self, workloads: &mut Workloads) {
        if workloads.voice.is_some() {
            info!("voice simulation is already enabled");
            return;
        }
        self.config.voice_enabled = true;
        match self.load_voice().await {
            Ok(Some(library)) => {
                info!("voice simulation enabled from console");
                workloads.voice = Some(self.start_voice(library));
            }
            Ok(None) if self.shutdown.is_requested() => {}
            Ok(None) => warn!("voice command ignored: no usable audio files found"),
            Err(err) => warn!("voice command failed: {err:#}"),
        }
    }

    async fn extend_population(&mut self, count: usize) {
        info!("adding {count} clients from console");
        match self.add(count).await {
            Ok(added) => {
                self.config.client_count = self.config.client_count.saturating_add(added);
                info!(
                    "added {added} clients; population target is now {}",
                    self.config.client_count
                );
            }
            Err(err) => {
                self.config.client_count = self.clients.lock().await.len();
                warn!(
                    "failed to add clients: {err:#}; population target is {}",
                    self.config.client_count
                );
            }
        }
    }

    fn report(&self) {
        if let Err(error) = self.write_avatar_csv() {
            warn!("avatar observer report failed: {error:#}");
        }
        if let Err(error) = self.write_scene_csv() {
            warn!("scene observer report failed: {error:#}");
        }
        if self.config.observe_avatar_csv.is_none() && self.args.observe_scene_csv.is_none() {
            warn!("no observer CSV path configured for report");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{shutdown::Shutdown, ClientOptions, EnvSettings};

    fn test_run(duration_secs: Option<u64>) -> ClientRun {
        let dir = tempfile::tempdir().unwrap();
        let args = ClientOptions {
            config: dir.path().join("Config.xml"),
            duration_secs,
            quit_batch_size: 7,
            quit_batch_delay_ms: 11,
            ..ClientOptions::default()
        };
        ClientRun::prepare(args, EnvSettings::read(|_| None, 1), Shutdown::new(), None).unwrap()
    }

    #[tokio::test]
    async fn closed_console_waits_for_shutdown() {
        let mut run = test_run(None);
        let shutdown = run.shutdown.clone();
        let (tx, rx) = mpsc::unbounded_channel();
        drop(tx);
        let mut tasks = Workloads::default();
        let listen = run.listen(rx, &mut tasks);
        tokio::pin!(listen);
        tokio::select! {
            biased;
            _ = &mut listen => panic!("closing the command stream must not end a run"),
            _ = std::future::ready(()) => {}
        }
        shutdown.request();
        let quit = time::timeout(Duration::from_millis(500), listen)
            .await
            .unwrap();
        assert_eq!(quit.batch_size, 7);
        assert_eq!(quit.delay, Duration::from_millis(11));
    }

    #[tokio::test]
    async fn immediate_deadline_precedes_queued_quit_and_quit_overrides_are_clamped() {
        for (duration, expected_size, expected_ms) in [(Some(0), 7, 11), (None, 1, 0)] {
            let mut run = test_run(duration);
            let (tx, rx) = mpsc::unbounded_channel();
            tx.send(ConsoleCommand::Quit {
                batch_size: Some(0),
                delay_ms: Some(0),
            })
            .unwrap();
            let quit = run.listen(rx, &mut Workloads::default()).await;
            assert_eq!(quit.batch_size, expected_size);
            assert_eq!(quit.delay, Duration::from_millis(expected_ms));
        }
    }
}
