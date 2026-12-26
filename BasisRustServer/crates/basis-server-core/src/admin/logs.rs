//! Log collection, transfer and deletion for authorized server administrators.
use super::*;
use std::fs;

const LOG_BUNDLE_CHUNK_SIZE: usize = 32 * 1024;
const LOG_BUNDLE_MAX_RAW_BYTES: usize = 256 * 1024 * 1024;

struct PreparedLogBundle {
    payload: Vec<u8>,
    raw_len: usize,
    file_count: usize,
    compressed: bool,
}

pub(super) async fn send_log_bundle(state: &ServerState, peer: PeerId) -> Result<()> {
    if !state.config.read().has_file_support {
        send_admin_text(
            state,
            peer,
            "File support is disabled on this server; there are no logs to pull.",
        )
        .await?;
        return Ok(());
    }

    let base_dir = state
        .config_path
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let prepared = tokio::task::spawn_blocking(move || build_log_bundle(&base_dir))
        .await
        .context("joining log bundle worker")??;
    let Some(prepared) = prepared else {
        send_admin_text(state, peer, "No log files were found to send.").await?;
        return Ok(());
    };

    let server_name = sanitize_log_bundle_name(&state.config.read().server_name);
    let total_chunks = prepared.payload.len().div_ceil(LOG_BUNDLE_CHUNK_SIZE);
    let mut begin = NetWriter::new();
    AdminRequest {
        mode: AdminRequestMode::LogBundleBegin,
    }
    .serialize(&mut begin)?;
    begin.put_string(&server_name)?;
    begin.put_string("logs")?;
    begin.put_bool(prepared.compressed);
    begin.put_i32(prepared.payload.len() as i32);
    begin.put_i32(prepared.raw_len as i32);
    begin.put_i32(total_chunks as i32);
    send_admin_payload_to_peer(state, peer, begin.into_vec()).await?;

    for (index, chunk) in prepared.payload.chunks(LOG_BUNDLE_CHUNK_SIZE).enumerate() {
        let mut writer = NetWriter::new();
        AdminRequest {
            mode: AdminRequestMode::LogBundleChunk,
        }
        .serialize(&mut writer)?;
        writer.put_i32(index as i32);
        writer.put_bytes_with_length(chunk)?;
        send_admin_payload_to_peer(state, peer, writer.into_vec()).await?;
    }

    let mut end = NetWriter::new();
    AdminRequest {
        mode: AdminRequestMode::LogBundleEnd,
    }
    .serialize(&mut end)?;
    end.put_bool(true);
    end.put_string(&format!(
        "Sent {} log file(s), {} KB compressed.",
        prepared.file_count,
        prepared.payload.len() / 1024
    ))?;
    send_admin_payload_to_peer(state, peer, end.into_vec()).await?;
    Ok(())
}

fn build_log_bundle(base_dir: &Path) -> Result<Option<PreparedLogBundle>> {
    let mut raw = vec![0u8; 4];
    let mut file_count = 0usize;
    append_log_directory(
        &mut raw,
        &mut file_count,
        &base_dir.join(ServerConfig::LOGS_FOLDER_NAME),
        "logs",
    )?;
    append_log_directory(
        &mut raw,
        &mut file_count,
        &base_dir.join("CrashReports"),
        "CrashReports",
    )?;
    if file_count == 0 {
        return Ok(None);
    }
    anyhow::ensure!(
        raw.len() <= LOG_BUNDLE_MAX_RAW_BYTES,
        "log bundle exceeds {} bytes",
        LOG_BUNDLE_MAX_RAW_BYTES
    );
    raw[..4].copy_from_slice(&(file_count as i32).to_le_bytes());
    let raw_len = raw.len();
    let compressed = lz4_flex::block::compress(&raw);
    let (payload, is_compressed) = if compressed.len() < raw.len() {
        (compressed, true)
    } else {
        (raw, false)
    };
    Ok(Some(PreparedLogBundle {
        payload,
        raw_len,
        file_count,
        compressed: is_compressed,
    }))
}

fn append_log_directory(
    raw: &mut Vec<u8>,
    file_count: &mut usize,
    root: &Path,
    prefix: &str,
) -> Result<()> {
    if !root.is_dir() {
        return Ok(());
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).with_context(|| format!("reading {}", dir.display()))? {
            let entry = entry?;
            let path = entry.path();
            let file_type = entry.file_type()?;
            if file_type.is_dir() {
                stack.push(path);
                continue;
            }
            if !file_type.is_file() {
                continue;
            }
            let relative = path.strip_prefix(root).unwrap_or(&path);
            let relative = relative
                .components()
                .map(|part| part.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            let entry_name = format!("{prefix}/{relative}");
            let bytes = match fs::read(&path) {
                Ok(bytes) => bytes,
                Err(err) => {
                    warn!("skipping log file {}: {err}", path.display());
                    continue;
                }
            };
            let projected = raw
                .len()
                .saturating_add(entry_name.len())
                .saturating_add(bytes.len())
                .saturating_add(16);
            anyhow::ensure!(
                projected <= LOG_BUNDLE_MAX_RAW_BYTES,
                "log bundle exceeds {} bytes",
                LOG_BUNDLE_MAX_RAW_BYTES
            );
            write_binary_writer_string(raw, &entry_name);
            raw.extend_from_slice(&(bytes.len() as i32).to_le_bytes());
            raw.extend_from_slice(&bytes);
            *file_count += 1;
        }
    }
    Ok(())
}

fn write_binary_writer_string(out: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    let mut length = bytes.len() as u32;
    while length >= 0x80 {
        out.push((length as u8) | 0x80);
        length >>= 7;
    }
    out.push(length as u8);
    out.extend_from_slice(bytes);
}

fn sanitize_log_bundle_name(value: &str) -> String {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return "server".to_string();
    }
    let mut safe = String::with_capacity(trimmed.len());
    for ch in trimmed.chars() {
        if matches!(
            ch,
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' | ' '
        ) || ch.is_control()
        {
            safe.push('_');
        } else {
            safe.push(ch);
        }
    }
    if safe.is_empty() {
        "server".to_string()
    } else {
        safe
    }
}

pub(super) async fn delete_all_logs(state: &ServerState, peer: PeerId) -> Result<()> {
    if !state.config.read().has_file_support {
        send_admin_text(
            state,
            peer,
            "File support is disabled on this server; there are no logs to delete.",
        )
        .await?;
        return Ok(());
    }
    let base_dir = state
        .config_path
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let deleted = tokio::task::spawn_blocking(move || -> Result<usize> {
        let mut deleted = 0usize;
        deleted += delete_directory_files(&base_dir.join(ServerConfig::LOGS_FOLDER_NAME))?;
        deleted += delete_directory_files(&base_dir.join("CrashReports"))?;
        Ok(deleted)
    })
    .await
    .context("joining log deletion worker")??;
    state.error_report_hashes.clear();
    send_admin_text(
        state,
        peer,
        &format!("Deleted {deleted} log/crash file(s) from logs/ and CrashReports/."),
    )
    .await?;
    Ok(())
}

fn delete_directory_files(root: &Path) -> Result<usize> {
    if !root.is_dir() {
        return Ok(0);
    }
    let mut deleted = 0usize;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).with_context(|| format!("reading {}", dir.display()))? {
            let entry = entry?;
            let path = entry.path();
            let file_type = entry.file_type()?;
            if file_type.is_dir() {
                stack.push(path);
            } else if file_type.is_file() {
                match fs::remove_file(&path) {
                    Ok(()) => deleted += 1,
                    Err(err) => warn!("could not delete log file {}: {err}", path.display()),
                }
            }
        }
    }
    Ok(deleted)
}
