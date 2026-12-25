mod console;

use anyhow::Result;
use clap::Parser;
use std::time::Duration;

#[cfg(all(windows, feature = "windows-mimalloc"))]
#[global_allocator]
// Default Windows allocator, matching the server; Linux keeps its existing path.
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()))
        .init();
    let args = basis_client_core::ClientOptions::parse();
    let settings = basis_client_core::EnvSettings::from_env();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(settings.tokio_workers())
        .enable_all()
        .thread_name("basis-tokio")
        .build()?;
    let result = runtime.block_on(settings.run(args, || {
        let (commands_tx, commands_rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(console::console_input(commands_tx));
        commands_rx
    }));
    // Tokio's async stdin is backed by a blocking helper. Give normal tasks time to finish,
    // but do not wait forever for that helper when Ctrl+C interrupts the client.
    runtime.shutdown_timeout(Duration::from_secs(1));
    result
}
