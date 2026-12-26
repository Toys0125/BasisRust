//! Default library edits validate the candidate wire payload before publication.
use super::*;
use basis_server_resources::DefaultLibrary;
use std::path::PathBuf;

#[derive(Debug)]
pub(super) struct Library {
    path: PathBuf,
    items: Mutex<DefaultLibrary>,
    // Joins only need the last committed packet, even during a slow file write.
    wire: RwLock<Option<Bytes>>,
}

impl Library {
    pub(super) fn load(base_dir: &Path, files: bool) -> Result<Self> {
        let path = base_dir.join(ServerConfig::DEFAULT_LIBRARY_FOLDER_NAME);
        let items = if files {
            DefaultLibrary::load_xml_dir(&path)?
        } else {
            DefaultLibrary::default()
        };
        let wire = match items.encode_library() {
            Ok(wire) => Some(wire.into()),
            Err(error) => {
                warn!("default library loaded but cannot be broadcast: {error:#}; remove entries to fit the client packet limit");
                None
            }
        };
        Ok(Self {
            path,
            items: Mutex::new(items),
            wire: RwLock::new(wire),
        })
    }

    pub(super) fn wire(&self) -> Option<Bytes> {
        self.wire.read().clone()
    }

    #[cfg(test)]
    pub(super) fn item_count(&self) -> usize {
        self.items.lock().entries.len()
    }

    fn apply(&self, mode: AdminRequestMode, body: &[u8], files: bool) -> Result<Option<Bytes>> {
        let mut reader = NetReader::new(body);
        let mut items = self.items.lock();
        let mut candidate = items.clone();
        let wire = if mode == AdminRequestMode::AddDefaultLibraryItem {
            let item_mode = reader.get_u8()?;
            let url = reader.get_string()?;
            let password = reader.get_string()?;
            candidate.add_item_in_memory(item_mode, &url, &password)?;
            let wire = candidate.encode_library()?;
            if files {
                items.add_item(&self.path, item_mode, &url, &password)?;
            } else {
                *items = candidate;
            }
            Some(Bytes::from(wire))
        } else {
            let url = reader.get_string()?;
            candidate.remove_item_in_memory(&url)?;
            // Existing oversized collections remain editable until enough entries are removed.
            let wire = candidate.encode_library().ok().map(Bytes::from);
            if files {
                items.remove_item(&self.path, &url)?;
            } else {
                *items = candidate;
            }
            wire
        };
        // Publish before releasing the items lock so a slower writer cannot
        // replace a newer packet with a stale snapshot.
        *self.wire.write() = wire.clone();
        Ok(wire)
    }
}

pub(super) async fn handle_library(
    state: &ServerState,
    peer: PeerId,
    mode: AdminRequestMode,
    body: Bytes,
) -> Result<()> {
    let _serial = state.admin_runtime.persistent_edits.lock().await;
    let result = run_edit(state, body, move |state, body| {
        let files = state.config.read().has_file_support;
        state.admin_runtime.library.apply(mode, body, files)
    })
    .await;
    match result {
        Ok(Some(wire)) => {
            state
                .broadcast(
                    channels::SERVER_LIBRARY,
                    DeliveryMethod::ReliableOrdered,
                    &wire,
                    None,
                )
                .await;
            send_admin_text(state, peer, "Default library updated.").await?;
        }
        Ok(None) => {
            warn!("default library updated but still exceeds client packet limits");
            send_admin_text(
                state,
                peer,
                "Default library updated; remove more entries to fit the client packet limit.",
            )
            .await?;
        }
        Err(err) => {
            send_admin_text(
                state,
                peer,
                &format!("Default library update failed: {err:#}"),
            )
            .await?
        }
    }
    Ok(())
}
