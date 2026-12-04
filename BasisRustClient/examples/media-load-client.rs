use anyhow::Result;
use basis_client_core::{run_media_benchmark, MediaBenchmarkOptions};
use clap::Parser;
use std::path::PathBuf;
#[derive(Parser)]
#[command(about = "Video clip/cache and live screen-share transport benchmark")]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    ip: String,
    #[arg(long)]
    port: u16,
    #[arg(long, default_value_t = 500)]
    clients: usize,
    #[arg(long)]
    shares: usize,
    #[arg(long,value_parser=["clip","live"])]
    mode: String,
    #[arg(long)]
    fixture: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long)]
    start_file: PathBuf,
    #[arg(long, default_value_t = 60)]
    window_seconds: u64,
    #[arg(long, default_value_t = 180)]
    timeout_seconds: u64,
    #[arg(long, default_value_t = 8)]
    workers: usize,
}
fn main() -> Result<()> {
    let a = Args::parse();
    let _ = tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "warn".into()))
        .try_init();
    let options = MediaBenchmarkOptions {
        config_path: a.config,
        ip: a.ip,
        port: a.port,
        clients: a.clients,
        shares: a.shares,
        mode: a.mode,
        fixture: a.fixture,
        output: a.output,
        start_file: a.start_file,
        window_seconds: a.window_seconds,
        timeout_seconds: a.timeout_seconds,
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(a.workers.max(1))
        .enable_all()
        .build()?
        .block_on(run_media_benchmark(options, a.workers))
}
