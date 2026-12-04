//! Headless Basis client connection, simulation, and population runtime.
//! Wire definitions and codecs are shared with the server's protocol and transport crates.

mod avatar;
mod client;
mod config;
mod diagnostics;
mod identity;
mod image_benchmark;
mod media_benchmark;
mod net;
mod observer;
mod observer_sequence;
mod observer_session;
mod packet_diagnostics;
mod persistence;
mod population;
mod receiver;
mod runtime;
mod scene;
mod simulation;
mod strict_config;
mod transport;
mod voice;
mod voice_diagnostics;
mod wire;

#[cfg(test)]
mod tests;

pub use config::{ClientOptions, Config};
pub use image_benchmark::ImageBenchmarkOptions;
pub use runtime::run_image_benchmark;
pub use runtime::{run, ConsoleCommand};

pub use media_benchmark::MediaBenchmarkOptions;
pub use runtime::run_media_benchmark;
