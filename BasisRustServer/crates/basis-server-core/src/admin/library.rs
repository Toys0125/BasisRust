//! Default library edits validate the candidate wire payload before publication.
use super::*;

pub(super) async fn handle_library(
    state: &ServerState,
    peer: PeerId,
    mode: AdminRequestMode,
    reader: &mut NetReader<'_>,
) -> Result<()> {
    let file_support = state.config.read().has_file_support;
    let result = (|| -> Result<Option<Vec<u8>>> {
        let mut library = state.admin_runtime.library.write();
        let mut candidate = library.clone();
        if mode == AdminRequestMode::AddDefaultLibraryItem {
            let item_mode = reader.get_u8()?;
            let url = reader.get_string()?;
            let password = reader.get_string()?;
            candidate.add_item_in_memory(item_mode, &url, &password)?;
            let wire = candidate.encode_library()?;
            if file_support {
                library.add_item(
                    &state.admin_runtime.library_path,
                    item_mode,
                    &url,
                    &password,
                )?;
            } else {
                *library = candidate;
            }
            Ok(Some(wire))
        } else {
            let url = reader.get_string()?;
            candidate.remove_item_in_memory(&url)?;
            // Existing oversized collections remain editable until enough entries are removed.
            let wire = candidate.encode_library().ok();
            if file_support {
                library.remove_item(&state.admin_runtime.library_path, &url)?;
            } else {
                *library = candidate;
            }
            Ok(wire)
        }
    })();
    match result {
        Ok(wire) => {
            *state.admin_runtime.library_wire.write() = wire.clone();
            if let Some(wire) = wire {
                state
                    .broadcast(
                        channels::SERVER_LIBRARY,
                        DeliveryMethod::ReliableOrdered,
                        &wire,
                        None,
                    )
                    .await;
                send_admin_text(state, peer, "Default library updated.").await?;
            } else {
                warn!("default library updated but still exceeds client packet limits");
                send_admin_text(
                    state,
                    peer,
                    "Default library updated; remove more entries to fit the client packet limit.",
                )
                .await?;
            }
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
