use anyhow::Result;
use basis_atomic_file::{sync_directory, Symlinks};
use std::{fs, io, path::Path};

pub mod admin;
pub mod backend;
mod legacy_database;
pub mod player;
#[cfg(feature = "sql-storage")]
pub mod sql;

pub use legacy_database::{BasisData, PersistentDatabase};

fn atomic_write_with(
    path: &Path,
    write: impl FnOnce(&mut fs::File) -> io::Result<()>,
    sync_parent: impl FnOnce(&Path) -> io::Result<()>,
) -> Result<()> {
    basis_atomic_file::write_with(path, Symlinks::Follow, write, sync_parent)
}
