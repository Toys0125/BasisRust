//! Runtime hooks shared with realtime ingestion and the permission update loop.
use super::*;
use crate::admin::sync_permission_changes;

pub(super) use crate::admin::{is_text_muted, is_voice_muted};

pub(super) fn spawn_permission_updates(state: ServerState) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(50));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while !state.shutdown.load(Ordering::Relaxed) {
            interval.tick().await;
            if let Err(err) = sync_permission_changes(&state).await {
                warn!("permission update failed: {err:#}");
            }
            if let Err(err) = state.permissions.save_if_due() {
                warn!("permission save failed: {err:#}");
            }
        }
        if let Err(err) = state.permissions.flush_pending_save() {
            warn!("permission shutdown save failed: {err:#}");
        }
    })
}
