//! Public server contracts exercised over real loopback UDP sessions.
use basis_server_core::{ServerConfig, ServerState};

// Compile the same client used by the in-crate lifecycle tests without exposing
// any test helpers in the server library.
#[path = "../../src/test_support/loopback.rs"]
mod test_support;

mod admin;
mod identity;
mod ownership;
mod storage;
