//! Run lifecycle. Preparation has no network side effects. Once startup has
//! published a client, both startup errors and normal exits drain the population.
mod console;
mod setup;
mod workloads;

use crate::config::Config;
use crate::image_benchmark::ImageBenchmarkOptions;
use crate::population::{add_clients, disconnect_clients_in_batches, ManagedClients};
use crate::receiver::{shared_maintenance_loop, shared_receive_loop};
use crate::shutdown::Shutdown;
use crate::simulation::{CadenceOptions, SpawnLayout};
use crate::transport::{ConnectOptions, MaintenanceOptions};
use crate::{ClientOptions, EnvSettings};
use anyhow::{anyhow, Result};
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

#[derive(Debug, PartialEq, Eq)]
pub enum ConsoleCommand {
    EnableVoice,
    AddClients(usize),
    Report,
    Quit {
        batch_size: Option<usize>,
        delay_ms: Option<u64>,
    },
}

struct RunShutdown {
    shutdown: Shutdown,
    signal_task: tokio::task::AbortHandle,
}

impl Drop for RunShutdown {
    fn drop(&mut self) {
        self.shutdown.request();
        self.signal_task.abort();
    }
}

/// Run the client population on the caller's Tokio runtime.
///
/// The callback starts the command source after the initial population is connected.
/// A closed command channel disables interactive commands; Ctrl+C and duration limits
/// continue to control shutdown. Logging and runtime creation belong to the caller.
pub async fn run(
    args: ClientOptions,
    worker_threads: usize,
    start_console: impl FnOnce() -> mpsc::UnboundedReceiver<ConsoleCommand>,
) -> Result<()> {
    run_internal(
        args,
        worker_threads,
        start_console,
        EnvSettings::from_env(),
        None,
    )
    .await
}

impl EnvSettings {
    /// Run on a runtime built with this snapshot's `tokio_workers()` count.
    pub async fn run(
        self,
        args: ClientOptions,
        start_console: impl FnOnce() -> mpsc::UnboundedReceiver<ConsoleCommand>,
    ) -> Result<()> {
        run_internal(args, self.tokio_workers(), start_console, self, None).await
    }
}

pub async fn run_image_benchmark(
    options: ImageBenchmarkOptions,
    worker_threads: usize,
) -> Result<()> {
    let (tx, rx) = mpsc::unbounded_channel();
    drop(tx);
    let args = ClientOptions {
        config: options.config_path.clone(),
        ip: Some(options.ip.clone()),
        port: Some(options.port),
        clients: Some(options.clients),
        no_reconnect: true,
        no_movement: true,
        ..ClientOptions::default()
    };
    run_internal(
        args,
        worker_threads,
        || rx,
        EnvSettings::from_env(),
        Some(options),
    )
    .await
}

async fn run_internal(
    args: ClientOptions,
    worker_threads: usize,
    start_console: impl FnOnce() -> mpsc::UnboundedReceiver<ConsoleCommand>,
    settings: EnvSettings,
    image_options: Option<ImageBenchmarkOptions>,
) -> Result<()> {
    args.validate()?;
    let guard = RunShutdown::install().await;
    info!("tokio runtime workers={worker_threads}");
    let mut run = ClientRun::prepare(args, settings, guard.shutdown.clone(), image_options)?;
    let voice = run.initial_voice().await;
    if run.shutdown.is_requested() {
        return Ok(());
    }

    if let Err(error) = run.connect_population().await {
        run.shutdown.request();
        disconnect_clients_in_batches(&run.clients, run.connect.batch_size, Duration::ZERO).await;
        return Err(error);
    }

    let mut workloads = run.start_workloads(voice).await;
    let quit = run.listen(start_console(), &mut workloads).await;
    run.shutdown.request();
    let result = workloads.finish(&run).await;
    info!(
        "shutting down clients in batches of {} ({}ms between batches)",
        quit.batch_size,
        quit.delay.as_millis()
    );
    disconnect_clients_in_batches(&run.clients, quit.batch_size, quit.delay).await;
    result
}

impl RunShutdown {
    async fn install() -> Self {
        let shutdown = Shutdown::new();
        let signal_shutdown = shutdown.clone();
        let (signal_ready_tx, signal_ready_rx) = tokio::sync::oneshot::channel();
        let signal_task = tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                result = tokio::signal::ctrl_c() => result,
                // The first branch registers the listener before this branch signals readiness.
                _ = async {
                    let _ = signal_ready_tx.send(());
                    std::future::pending::<()>().await;
                } => unreachable!(),
            };
            if let Err(err) = result {
                warn!("failed to listen for Ctrl+C: {err}");
                return;
            }
            info!("shutdown requested");
            signal_shutdown.request();
        });
        let guard = Self {
            shutdown,
            signal_task: signal_task.abort_handle(),
        };
        let _ = signal_ready_rx.await;
        guard
    }
}

struct ClientRun {
    args: ClientOptions,
    settings: EnvSettings,
    config: Config,
    clients: ManagedClients,
    shutdown: Shutdown,
    spawn_layout: SpawnLayout,
    cadence: CadenceOptions,
    connect: ConnectOptions,
    maintenance: MaintenanceOptions,
}

impl ClientRun {
    fn start_maintenance(&self) {
        if self.maintenance.shared {
            info!("shared client maintenance enabled");
            let maintenance_task = tokio::spawn(shared_maintenance_loop(
                self.clients.clone(),
                self.maintenance.refresh.clone(),
                self.shutdown.clone(),
            ));
            let maintenance_shutdown = self.shutdown.clone();
            tokio::spawn(async move {
                let result = maintenance_task.await;
                if maintenance_shutdown.is_requested() {
                    return;
                }
                match result {
                    Ok(()) => error!("shared client maintenance worker stopped unexpectedly"),
                    Err(err) => error!("shared client maintenance worker failed: {err}"),
                }
                maintenance_shutdown.request();
            });
        } else {
            info!("shared client maintenance disabled; using per-client maintenance timers");
        }
    }

    async fn add(&self, count: usize) -> Result<usize> {
        add_clients(
            &self.clients,
            &self.config,
            count,
            self.spawn_layout,
            self.connect,
            &self.maintenance,
            &self.shutdown,
        )
        .await
    }

    async fn connect_population(&self) -> Result<()> {
        let target = self.config.client_count;
        info!(
            "starting {} clients against {}:{}",
            target, self.config.ip, self.config.port
        );
        self.start_maintenance();
        let added = self.add(target).await?;
        if added != target && !self.shutdown.is_requested() {
            return Err(anyhow!(
                "initial client startup stopped after {added}/{target} clients"
            ));
        }

        // Hand authenticated sockets to the shared Linux receiver before failure recovery. This keeps
        // the Tokio runtime free to complete/retry the small number of failed joins instead of asking
        // it to service hundreds of already-connected per-client receive tasks during the recovery
        // window.
        let shared_receive_enabled = self.settings.receive.shared;
        if shared_receive_enabled && !self.shutdown.is_requested() {
            info!("shared client receive enabled");
            tokio::spawn(shared_receive_loop(
                self.clients.clone(),
                self.shutdown.clone(),
                self.settings.receive,
            ));
        } else if !shared_receive_enabled {
            info!("shared client receive disabled; using per-client receive tasks");
        }

        if let Some(session) = &self.config.image_benchmark {
            let snapshot = self.clients.lock().await.clone();
            session.prepare(&snapshot, &self.shutdown).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::sync::{Mutex, Notify};
    use tokio::time;

    #[tokio::test]
    async fn library_rejects_mixed_cadence_conflicts_before_loading_config() {
        for sync_batching in [false, true] {
            let args = ClientOptions {
                config: std::env::temp_dir()
                    .join(uuid::Uuid::new_v4().to_string())
                    .join("Config.xml"),
                mixed_avatar_cadence: true,
                sync_batching,
                unity_avatar_policy: !sync_batching,
                no_spread: true,
                ..ClientOptions::default()
            };
            let error = run(args, 1, || panic!("unexpected console startup"))
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("--mixed-avatar-cadence"),
                "{error:#}"
            );
        }
    }

    #[tokio::test]
    async fn run_shutdown_stops_maintenance_and_signal_listener_on_success_and_error() {
        fn finish_run(guard: RunShutdown, fail: bool) -> Result<()> {
            let _guard = guard;
            if fail {
                return Err(anyhow!("startup failed"));
            }
            Ok(())
        }

        for fail in [false, true] {
            let shutdown = Shutdown::new();
            let signal_task = tokio::spawn(std::future::pending::<()>());
            let maintenance = tokio::spawn(shared_maintenance_loop(
                Arc::new(Mutex::new(Vec::new())),
                Arc::new(Notify::new()),
                shutdown.clone(),
            ));
            let guard = RunShutdown {
                shutdown: shutdown.clone(),
                signal_task: signal_task.abort_handle(),
            };

            assert_eq!(finish_run(guard, fail).is_err(), fail);
            assert!(shutdown.is_requested());
            assert!(signal_task.await.unwrap_err().is_cancelled());
            time::timeout(Duration::from_secs(1), maintenance)
                .await
                .expect("shared maintenance must stop when run exits")
                .unwrap();
        }
    }
}
