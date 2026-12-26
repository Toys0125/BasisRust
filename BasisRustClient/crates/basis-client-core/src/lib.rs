//! Headless Basis client connection, simulation, and population runtime.
//! Wire definitions and codecs are shared with the server's protocol and transport crates.

mod auth;
mod avatar;
mod client;
mod config;
mod diagnostics;
mod environment;
mod identity;
mod image_benchmark;
mod net;
mod observer;
mod observer_sequence;
mod observer_session;
mod options;
mod packet_diagnostics;
mod persistence;
mod population;
mod receiver;
mod runtime;
mod scene;
mod shutdown;
mod simulation;
mod strict_config;
mod transport;
mod voice;
mod voice_diagnostics;
mod wire;

#[cfg(test)]
mod tests;

pub use config::Config;
pub use environment::EnvSettings;
pub use image_benchmark::ImageBenchmarkOptions;
pub use options::ClientOptions;
pub use runtime::run_image_benchmark;
pub use runtime::{run, ConsoleCommand};
