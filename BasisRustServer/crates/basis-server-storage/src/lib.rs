use anyhow::{Context, Result};
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

pub mod admin;
pub mod backend;
mod legacy_database;
pub mod player;
#[cfg(feature = "sql-storage")]
pub mod sql;
#[cfg(windows)]
mod windows_metadata;

pub use legacy_database::{BasisData, PersistentDatabase};

// Adapt the moderation/permissions same-directory write-sync-replace pattern.
// Unique, exclusively created temporary files avoid clobbering another save or
// an interrupted save. RAII removes this save's temporary file on any failure.
fn atomic_write_with(
    path: &Path,
    write: impl FnOnce(&mut fs::File) -> io::Result<()>,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<()> {
    // Follow a configured file symlink, including a dangling link to a new
    // snapshot, just as the original direct write did. Replace its destination.
    let resolved = resolve_database_path(path)
        .with_context(|| format!("resolving database {}", path.display()))?;
    let path = resolved.as_path();
    let metadata = SavedMetadata::read(path)
        .with_context(|| format!("inspecting existing database {}", path.display()))?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)
        .with_context(|| format!("creating database directory {}", parent.display()))?;
    let mut temporary = tempfile::Builder::new()
        .prefix(".basis-database-")
        .suffix(".tmp")
        .tempfile_in(parent)
        .with_context(|| format!("creating temporary database in {}", parent.display()))?;
    write(temporary.as_file_mut())
        .with_context(|| format!("writing temporary database for {}", path.display()))?;
    temporary
        .as_file_mut()
        .flush()
        .with_context(|| format!("flushing temporary database for {}", path.display()))?;
    if let Some(metadata) = metadata {
        metadata
            .apply(&temporary)
            .with_context(|| format!("preserving database metadata for {}", path.display()))?;
    }
    temporary
        .as_file()
        .sync_all()
        .with_context(|| format!("syncing temporary database for {}", path.display()))?;

    // Close before replacement. tempfile uses overwrite-capable rename on Unix
    // and MoveFileExW(REPLACE_EXISTING) on Windows, never delete-then-rename.
    // Dropping the TempPath from a failed persist removes the uncommitted file.
    temporary
        .into_temp_path()
        .persist(path)
        .map_err(|error| error.error)
        .with_context(|| format!("replacing database {}", path.display()))?;
    // Replacement has committed. Report durability failure without implying
    // that the old snapshot is still present, and never roll back/delete it.
    sync_parent(parent).with_context(|| {
        format!(
        "database {} was replaced, but syncing directory {} failed; crash durability is uncertain",
        path.display(), parent.display()
    )
    })?;
    Ok(())
}

fn resolve_database_path(path: &Path) -> io::Result<PathBuf> {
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
    Err(io::Error::other("too many database symlinks"))
}

struct SavedMetadata {
    metadata: fs::Metadata,
    #[cfg(unix)]
    attributes: Vec<(std::ffi::OsString, Vec<u8>)>,
    #[cfg(windows)]
    security: windows_metadata::Security,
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
        let metadata = file.metadata()?;
        #[cfg(unix)]
        let attributes = {
            use xattr::FileExt;
            list_attributes(&file)?
                .into_iter()
                .map(|name| {
                    let bytes = file.get_xattr(&name)?.ok_or_else(|| {
                        io::Error::other("database attribute changed while inspecting metadata")
                    })?;
                    Ok((name, bytes))
                })
                .collect::<io::Result<Vec<_>>>()?
        };
        #[cfg(windows)]
        let security = windows_metadata::Security::read(path)?;
        Ok(Some(Self {
            metadata,
            #[cfg(unix)]
            attributes,
            #[cfg(windows)]
            security,
        }))
    }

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
        #[cfg(windows)]
        {
            // A read-only target fails the write-access check before any save.
            // Copy its access policy before committing the replacement.
            let _ = self.metadata;
            self.security.apply(temporary.path())?;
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

fn sync_directory(parent: &Path) -> io::Result<()> {
    #[cfg(unix)]
    fs::File::open(parent)?.sync_all()?;
    // Windows does not offer the Unix directory-fsync contract. The temporary
    // file is synced before its atomic replacement on all supported platforms.
    #[cfg(not(unix))]
    let _ = parent;
    Ok(())
}
