use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{fs, io::Write, path::Path};

pub(super) fn read_xml<T: for<'de> Deserialize<'de> + Default>(
    path: &Path,
    root: &str,
) -> Result<T> {
    if !path.exists() {
        return Ok(T::default());
    }
    let xml = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let xml = xml.strip_prefix('\u{feff}').unwrap_or(&xml);
    let mut reader = quick_xml::Reader::from_str(xml);
    let mut root_seen = false;
    let mut depth = 0usize;
    loop {
        match reader
            .read_event()
            .with_context(|| format!("parsing {}", path.display()))?
        {
            quick_xml::events::Event::Start(e) => {
                if depth == 0 {
                    anyhow::ensure!(
                        !root_seen && e.name().as_ref() == root.as_bytes(),
                        "invalid root in {}: expected {root}",
                        path.display()
                    );
                    root_seen = true;
                }
                depth += 1;
            }
            quick_xml::events::Event::Empty(e) if depth == 0 => {
                anyhow::ensure!(
                    !root_seen && e.name().as_ref() == root.as_bytes(),
                    "invalid root in {}: expected {root}",
                    path.display()
                );
                root_seen = true;
            }
            quick_xml::events::Event::End(_) => {
                anyhow::ensure!(depth > 0, "unexpected closing tag in {}", path.display());
                depth -= 1;
            }
            quick_xml::events::Event::Text(e) if depth == 0 => {
                anyhow::ensure!(
                    e.as_ref().iter().all(u8::is_ascii_whitespace),
                    "text outside root in {}",
                    path.display()
                );
            }
            quick_xml::events::Event::Eof => {
                anyhow::ensure!(
                    root_seen && depth == 0,
                    "incomplete XML in {}",
                    path.display()
                );
                break;
            }
            _ => {}
        }
    }
    quick_xml::de::from_str(xml).with_context(|| format!("parsing {}", path.display()))
}
pub(super) fn write_xml<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let xml = quick_xml::se::to_string(value)
        .with_context(|| format!("serializing {}", path.display()))?;
    atomic_write(path, xml.as_bytes())
}
fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    atomic_write_with_directory_sync(path, bytes, sync_parent_directory)
}
fn atomic_write_with_directory_sync(
    path: &Path,
    bytes: &[u8],
    sync_directory: impl FnOnce(&Path) -> std::io::Result<()>,
) -> Result<()> {
    let temporary = path.with_extension("tmp");
    let mut file = fs::File::create(&temporary)
        .with_context(|| format!("creating {}", temporary.display()))?;
    file.write_all(bytes)
        .with_context(|| format!("writing {}", temporary.display()))?;
    file.sync_all()
        .with_context(|| format!("syncing {}", temporary.display()))?;
    drop(file);
    fs::rename(&temporary, path).with_context(|| format!("replacing {}", path.display()))?;
    // Rename commits the change. Returning an error afterward would prevent callers
    // from updating live restrictions even though their saved file has changed.
    if let Err(error) = sync_directory(path) {
        tracing::warn!(path = %path.display(), %error,
            "Moderation file replaced, but directory sync failed; crash durability is uncertain");
    }
    Ok(())
}
fn sync_parent_directory(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
pub(super) fn read_line_list_with_fallback(path: &Path, legacy: &str) -> Result<Vec<String>> {
    let fallback = path.with_file_name(legacy);
    let source = if path.exists() { path } else { &fallback };
    if !source.exists() {
        return Ok(Vec::new());
    }
    let text =
        fs::read_to_string(source).with_context(|| format!("reading {}", source.display()))?;
    let mut values: Vec<_> = text
        .strip_prefix('\u{feff}')
        .unwrap_or(&text)
        .lines()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    values.sort();
    values.dedup();
    Ok(values)
}
pub(super) fn write_line_list(path: &Path, values: &[String]) -> Result<()> {
    let text = values
        .iter()
        .filter(|v| !v.trim().is_empty())
        .map(|v| format!("{v}\n"))
        .collect::<String>();
    atomic_write(path, text.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{unique_temp_dir, ModerationLists};

    #[test]
    fn directory_sync_failure_still_reports_committed_moderation_write() {
        let dir = unique_temp_dir();
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("BasisBanList.txt");
        fs::write(&path, "old-user\n").unwrap();
        let result = atomic_write_with_directory_sync(&path, b"new-user\n", |path| {
            assert_eq!(fs::read_to_string(path).unwrap(), "new-user\n");
            Err(std::io::Error::other("injected directory-sync failure"))
        });
        assert!(
            result.is_ok(),
            "a committed write must update live restrictions"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "new-user\n");
        let reloaded = ModerationLists::file_backed(&dir).unwrap();
        assert!(reloaded.is_blacklisted("new-user"));
        assert!(!reloaded.is_blacklisted("old-user"));
        fs::remove_dir_all(dir).unwrap();
    }
}
