//! Durable, same-directory replacement for server state files.
//!
//! Until persist succeeds, the old file is untouched. A directory-sync error
//! afterwards means the new snapshot is visible but its durability is uncertain.

use anyhow::{Context, Result};
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

#[cfg(windows)]
mod windows_security;

/// Configured paths can be links to operator-managed files. Server-managed
/// entries such as moderation lists must never follow a substituted file link.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Symlinks {
    Follow,
    Replace,
}

pub fn write(path: &Path, links: Symlinks, bytes: &[u8]) -> Result<()> {
    write_with(path, links, |file| file.write_all(bytes), sync_directory)
}

/// The final callback receives the parent directory after replacement. This
/// lets moderation log a sync failure and still publish the committed change.
pub fn write_with(
    path: &Path,
    links: Symlinks,
    write: impl FnOnce(&mut fs::File) -> io::Result<()>,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<()> {
    let resolved;
    let path = match links {
        Symlinks::Follow => {
            resolved =
                resolve_path(path).with_context(|| format!("resolving {}", path.display()))?;
            resolved.as_path()
        }
        Symlinks::Replace => path,
    };
    let metadata = if links == Symlinks::Replace && path.is_symlink() {
        None
    } else {
        SavedMetadata::read(path)
            .with_context(|| format!("inspecting existing file {}", path.display()))?
    };
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)
        .with_context(|| format!("creating directory {}", parent.display()))?;
    let mut temporary = tempfile::Builder::new()
        .prefix(".basis-atomic-")
        .suffix(".tmp")
        .tempfile_in(parent)
        .with_context(|| format!("creating temporary file in {}", parent.display()))?;

    // Apply an existing Windows ACL before even the first byte of a password
    // or private record reaches the temporary file. On Unix tempfile starts
    // private and ownership, mode and xattrs are restored after the write.
    #[cfg(windows)]
    if let Some(metadata) = metadata {
        metadata
            .security
            .apply(temporary.path())
            .with_context(|| format!("preserving access rules for {}", path.display()))?;
    }
    write(temporary.as_file_mut())
        .with_context(|| format!("writing temporary file for {}", path.display()))?;
    temporary
        .as_file_mut()
        .flush()
        .with_context(|| format!("flushing temporary file for {}", path.display()))?;
    #[cfg(not(windows))]
    if let Some(metadata) = metadata {
        metadata
            .apply(&temporary)
            .with_context(|| format!("preserving metadata for {}", path.display()))?;
    }
    temporary
        .as_file()
        .sync_all()
        .with_context(|| format!("syncing temporary file for {}", path.display()))?;

    // Close the file before the overwrite-capable rename. TempPath cleans up
    // failures, including sharing violations on Windows.
    temporary
        .into_temp_path()
        .persist(path)
        .map_err(|error| error.error)
        .with_context(|| format!("replacing file {}", path.display()))?;
    sync_parent(parent).with_context(|| {
        format!(
            "{} was replaced, but syncing directory {} failed; crash durability is uncertain",
            path.display(),
            parent.display()
        )
    })?;
    Ok(())
}

fn resolve_path(path: &Path) -> io::Result<PathBuf> {
    let mut resolved = path.to_path_buf();
    for _ in 0..40 {
        match fs::symlink_metadata(&resolved) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                let target = fs::read_link(&resolved)?;
                resolved = if target.is_absolute() {
                    target
                } else {
                    resolved.parent().unwrap_or(Path::new(".")).join(target)
                };
            }
            Ok(_) => return Ok(resolved),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(resolved),
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::other("too many file symlinks"))
}

struct SavedMetadata {
    #[cfg(not(windows))]
    metadata: fs::Metadata,
    #[cfg(unix)]
    attributes: Vec<(std::ffi::OsString, Vec<u8>)>,
    #[cfg(windows)]
    security: windows_security::Security,
}

impl SavedMetadata {
    fn read(path: &Path) -> io::Result<Option<Self>> {
        // Check write access without truncation, preserving the old writer's
        // access checks even when the containing directory allows replacement.
        let file = match fs::OpenOptions::new().write(true).open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        #[cfg(not(windows))]
        let metadata = file.metadata()?;
        #[cfg(windows)]
        drop(file);
        #[cfg(unix)]
        let attributes = {
            use xattr::FileExt;
            list_attributes(&file)?
                .into_iter()
                .map(|name| {
                    let bytes = file.get_xattr(&name)?.ok_or_else(|| {
                        io::Error::other("file attribute changed while inspecting metadata")
                    })?;
                    Ok((name, bytes))
                })
                .collect::<io::Result<Vec<_>>>()?
        };
        #[cfg(windows)]
        let security = windows_security::Security::read(path)?;
        Ok(Some(Self {
            #[cfg(not(windows))]
            metadata,
            #[cfg(unix)]
            attributes,
            #[cfg(windows)]
            security,
        }))
    }

    #[cfg(not(windows))]
    fn apply(self, temporary: &tempfile::NamedTempFile) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::{fchown, MetadataExt};
            use xattr::FileExt;
            let file = temporary.as_file();
            let current = file.metadata()?;
            let uid = (current.uid() != self.metadata.uid()).then_some(self.metadata.uid());
            let gid = (current.gid() != self.metadata.gid()).then_some(self.metadata.gid());
            if uid.is_some() || gid.is_some() {
                fchown(file, uid, gid)?;
            }
            // chown and writes may clear mode bits; restore them afterward.
            file.set_permissions(self.metadata.permissions())?;
            // Access ACLs and other extended attributes must not be replaced
            // with the defaults inherited by the newly created temporary file.
            for name in list_attributes(file)? {
                if !self.attributes.iter().any(|(saved, _)| *saved == name) {
                    file.remove_xattr(name)?;
                }
            }
            for (name, bytes) in self.attributes {
                file.set_xattr(name, &bytes)?;
            }
        }
        #[cfg(not(any(unix, windows)))]
        temporary
            .as_file()
            .set_permissions(self.metadata.permissions())?;
        Ok(())
    }
}

#[cfg(unix)]
fn list_attributes(file: &fs::File) -> io::Result<Vec<std::ffi::OsString>> {
    use xattr::FileExt;
    match file.list_xattr() {
        Ok(attributes) => Ok(attributes.collect()),
        // Both snapshots live on the same filesystem. A filesystem without
        // extended-attribute support cannot have access ACLs to copy this way.
        Err(error) if error.kind() == io::ErrorKind::Unsupported => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}

pub fn sync_directory(parent: &Path) -> io::Result<()> {
    #[cfg(unix)]
    fs::File::open(parent)?.sync_all()?;
    // Windows does not offer the Unix directory-fsync contract. The temporary
    // file is synced before its atomic replacement on all supported platforms.
    #[cfg(not(unix))]
    let _ = parent;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn committed_file_is_visible_to_directory_sync() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested/permissions.xml");
        let error = write_with(
            &path,
            Symlinks::Replace,
            |file| file.write_all(b"updated"),
            |parent| {
                assert_eq!(parent, path.parent().unwrap());
                assert_eq!(fs::read(&path)?, b"updated");
                Err(io::Error::other("injected directory failure"))
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("was replaced"));
        assert_eq!(fs::read(&path).unwrap(), b"updated");
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn server_managed_entries_replace_links_without_writing_the_target() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("list.txt");
        let target = dir.path().join("unrelated.txt");
        fs::write(&target, b"unchanged").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&target, &path).unwrap();
        #[cfg(windows)]
        std::os::windows::fs::symlink_file(&target, &path).unwrap();

        write(&path, Symlinks::Replace, b"new").unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"unchanged");
        assert_eq!(fs::read(&path).unwrap(), b"new");
        assert!(!path.is_symlink());
    }

    #[test]
    fn failed_write_cleans_only_its_own_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.xml");
        let other = dir.path().join(".basis-atomic-other.tmp");
        fs::write(&path, b"previous").unwrap();
        fs::write(&other, b"other").unwrap();
        write_with(
            &path,
            Symlinks::Follow,
            |file| {
                file.write_all(b"partial")?;
                Err(io::Error::other("injected write failure"))
            },
            |_| panic!("no commit"),
        )
        .unwrap_err();
        assert_eq!(fs::read(&path).unwrap(), b"previous");
        assert_eq!(fs::read(&other).unwrap(), b"other");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }
}
