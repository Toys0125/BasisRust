mod commands;
mod completion;
mod live_status;
mod memory_reclaim;
mod shutdown;
mod terminal_guard;

use anyhow::{Context, Result};
use basis_server_config::ServerConfig;
use basis_server_core::{migrate_legacy_resource_dirs, ServerState};
use clap::Parser;
use commands::start_console_listener;
use live_status::{console_log_filter, start_output_worker};
use memory_reclaim::MemoryReclaim;
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::oneshot;
use tracing::{info, warn};

#[derive(Parser, Debug)]
#[command(author, version, about = "Basis Rust Server Console")]
struct Args {
    #[arg(long, default_value = "config/config.xml")]
    config: PathBuf,
    #[arg(long)]
    base_dir: Option<PathBuf>,
    #[arg(long)]
    no_console: bool,
    #[arg(long)]
    port: Option<u16>,
    #[arg(long, default_value = "info")]
    log_level: String,
    #[arg(long)]
    health_host: Option<String>,
    #[arg(long)]
    health_port: Option<u16>,
}

fn main() -> Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(console_log_filter(&args.log_level))
        .init();

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    let reclaim = MemoryReclaim::configure_runtime(&mut builder)?;
    let mut watchdog = shutdown::ShutdownWatchdog::new().context("starting shutdown watchdog")?;
    let runtime = builder.build().context("building Tokio runtime")?;
    let result = runtime.block_on(async_main(args, reclaim, &mut watchdog));
    // Cover startup errors and runtime destruction as well as normal shutdown.
    watchdog.arm(shutdown::SHUTDOWN_TIMEOUT);
    drop(runtime);
    if let Err(err) = &result {
        eprintln!("Error: {err:#}");
    }
    let flushed = shutdown::flush_output(None);
    if result.is_err() || !flushed {
        // Report and flush while still guarded; Rust's implicit Result error
        // output after main returns would otherwise run outside the deadline.
        std::process::exit(1);
    }
    drop(watchdog);
    Ok(())
}

#[cfg(windows)]
fn configure_windows_cpu_workers() -> Result<()> {
    let builder = rayon::ThreadPoolBuilder::new();
    let builder = if std::env::var_os("RAYON_NUM_THREADS").is_some() {
        // Preserve Rayon's normal explicit override, including zero/auto.
        builder
    } else {
        // More concurrent Winsock flushes can spend CPU contending in the
        // kernel instead of delivering sooner. Leave cores for transport and
        // use the measured per-socket ceiling unless explicitly overridden.
        let workers = std::thread::available_parallelism()
            .map(|count| count.get().min(basis_server_core::WORKERS_PER_SOCKET))
            .unwrap_or(1);
        builder.num_threads(workers)
    };
    builder
        .build_global()
        .context("initializing Windows CPU worker pool")?;
    info!(
        workers = rayon::current_num_threads(),
        "Windows CPU worker pool configured"
    );
    Ok(())
}

async fn async_main(
    args: Args,
    reclaim: Arc<MemoryReclaim>,
    watchdog: &mut shutdown::ShutdownWatchdog,
) -> Result<()> {
    #[cfg(windows)]
    configure_windows_cpu_workers()?;

    let base_dir = args.base_dir.clone().unwrap_or(
        std::env::current_exe()
            .context("resolving executable directory")?
            .parent()
            .context("executable has no parent directory")?
            .to_path_buf(),
    );

    let config_path = if args.config.is_absolute() {
        args.config.clone()
    } else {
        base_dir.join(&args.config)
    };
    let mut config = ServerConfig::load_or_create(&config_path)?;
    config.process_environment_overrides()?;
    config.validate_startup()?;
    if args.no_console {
        config.enable_console = false;
    }
    if let Some(port) = args.port {
        config.set_port = port;
    }
    if let Some(host) = args.health_host {
        config.health_check_host = host;
    }
    if let Some(port) = args.health_port {
        config.health_check_port = port;
    }

    if config.has_file_support {
        migrate_legacy_resource_dirs(&base_dir)?;
        std::fs::create_dir_all(base_dir.join(ServerConfig::LOGS_FOLDER_NAME))?;
        std::fs::create_dir_all(base_dir.join(ServerConfig::INITIAL_RESOURCES_FOLDER_NAME))?;
        std::fs::create_dir_all(base_dir.join(ServerConfig::DEFAULT_LIBRARY_FOLDER_NAME))?;
    }

    info!("Server Booting");
    let (server, shutdown_tx) =
        ServerState::start_with_config_path(config.clone(), &base_dir, &config_path).await?;
    server.set_memory_reclaim_epoch(reclaim.epoch.clone())?;
    if let Err(err) = server.start_health_server().await {
        watchdog.arm(shutdown::SHUTDOWN_TIMEOUT);
        request_shutdown(shutdown_tx);
        // Server workers already exist when health binding fails.
        if let Err(cleanup) = server.shutdown().await {
            warn!("startup failure cleanup failed: {cleanup:#}");
        }
        return Err(err);
    }

    let running = Arc::new(AtomicBool::new(true));
    let reclaim_task = tokio::spawn(Arc::clone(&reclaim).run(server.clone(), running.clone()));
    let console_running = running.clone();
    let terminal_view = Arc::new(terminal_guard::LiveViewCoordinator::new());
    let console_thread = config.enable_console.then(|| {
        start_console_listener(
            server.clone(),
            config_path.clone(),
            console_running,
            Arc::clone(&terminal_view),
        )
    });
    let status_interval = std::env::var("BASIS_STATUS_INTERVAL_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs);
    let (output_stop, output_thread) =
        match start_output_worker(server.clone(), running.clone(), status_interval) {
            Ok(worker) => worker,
            Err(err) => {
                watchdog.arm(shutdown::SHUTDOWN_TIMEOUT);
                terminal_view.begin_shutdown();
                running.store(false, Ordering::SeqCst);
                terminal_view.wait_for_cleanup().await;
                reclaim_task.abort();
                request_shutdown(shutdown_tx);
                if let Err(cleanup) = server.shutdown().await {
                    warn!("startup failure cleanup failed: {cleanup:#}");
                }
                return Err(err.into());
            }
        };

    // Keep the listener across timer polls so a delivered stop signal is not
    // discarded when the periodic branch wins select.
    let stop_signal = shutdown::stop_signal();
    tokio::pin!(stop_signal);
    let mut signal_error = None;
    loop {
        tokio::select! {
            result = &mut stop_signal => {
                if let Err(err) = result {
                    warn!("failed to listen for stop signal: {err}");
                    signal_error = Some(err);
                }
                running.store(false, Ordering::SeqCst);
                break;
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
                reclaim.epoch.poll_current_thread();
                if !running.load(Ordering::Relaxed) {
                    break;
                }
            }
        }
    }
    watchdog.arm(shutdown::SHUTDOWN_TIMEOUT);
    terminal_view.begin_shutdown();
    running.store(false, Ordering::SeqCst);
    terminal_view.wait_for_cleanup().await;
    reclaim_task.abort();
    let _ = output_stop.send(());
    request_shutdown(shutdown_tx);
    // Persistence runs before native joins. The independent watchdog covers
    // synchronous saves and runtime teardown that an async timeout cannot stop.
    let result = server.shutdown().await;
    if let Err(err) = reclaim_task.await {
        if !err.is_cancelled() {
            return Err(err).context("memory reclaim task failed during shutdown");
        }
    }
    // Output can block in an OS sink too. Join only after persistence, while
    // the independent watchdog still covers a stalled writer.
    let output_join = tokio::task::spawn_blocking(move || output_thread.join())
        .await
        .context("joining console output worker task")?;
    if output_join.is_err() {
        return Err(anyhow::anyhow!(
            "console output worker panicked during shutdown"
        ));
    }
    if let Some(thread) = console_thread {
        if thread.is_finished() && thread.join().is_err() {
            return Err(anyhow::anyhow!(
                "console input worker panicked during shutdown"
            ));
        }
        // Rustyline's blocking stdin read cannot be cancelled portably. A still
        // waiting input thread is detached; it never delays process termination.
    }
    match &result {
        Ok(()) => info!("Server shut down successfully."),
        Err(err) => warn!("server shutdown failed: {err:#}"),
    }
    result?;
    if let Some(err) = signal_error {
        return Err(err).context("stop signal listener failed");
    }
    Ok(())
}

fn request_shutdown(shutdown_tx: oneshot::Sender<()>) {
    let _ = shutdown_tx.send(());
}
