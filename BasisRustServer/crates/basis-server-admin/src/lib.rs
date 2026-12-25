//! Instance moderation, identity matching and global policy shared by the server.
mod global_state;
mod identity;
mod locomotion;
mod moderation;
mod persistence;

pub use global_state::GlobalState;
pub use identity::{normalize_identity, normalize_ip, same_identity};
pub use locomotion::LocomotionPolicy;
pub use moderation::{BannedPlayer, ModerationLists, MutedPlayer};

#[cfg(test)]
fn unique_temp_dir() -> std::path::PathBuf {
    use std::time::{SystemTime, UNIX_EPOCH};

    static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let pid = std::process::id();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("basis-admin-test-{pid}-{nanos}-{sequence}"))
}
