use std::{
    fs::{self, File, OpenOptions},
    io::ErrorKind,
    path::{Path, PathBuf},
};

use crate::config::expand_home;

/// The owner releases the guard only after its guarded work has drained.
pub(crate) struct StorageLock {
    _file: File,
}

#[cfg(unix)]
impl Drop for StorageLock {
    fn drop(&mut self) {
        // A child spawned on another thread can briefly retain a duplicate
        // descriptor until exec. Closing only our copy would leave flock held.
        if self._file.unlock().is_err() {
            eprintln!("[storage] could not explicitly release the local file lock");
        }
    }
}

/// Keep the local deployment guard alive until the Store and its HTTP users are gone.
pub(crate) struct StorageLocation {
    pub(crate) path: PathBuf,
    _guard: StorageLock,
    _temporary: Option<tempfile::TempDir>,
}

impl StorageLocation {
    pub(crate) fn prepare(path: &Path) -> Result<Self, String> {
        let (path, temporary) = if path.as_os_str().is_empty() || path == Path::new(":memory:") {
            // The provider uses separate connections. Ephemeral deployments share a
            // database in a private directory under the instance's data root.
            let dir = tempfile::Builder::new()
                .prefix(".engine-ephemeral-")
                .tempdir_in(".")
                .map_err(|_| "cannot create temporary SQLite directory")?;
            (dir.path().join("engine.db"), Some(dir))
        } else {
            (expand_home(path)?, None)
        };
        let path = file_location(&path)?;
        let guard_path = path.with_file_name("deployment-mode.lock");
        if path == guard_path {
            return Err("SQLite path conflicts with the deployment guard name".into());
        }
        verify_database_file(&path, true)?;
        let guard = lock_file(&guard_path).map_err(|error| match error {
            LockError::Held => "local deployment guard is already held by another process",
            LockError::Unavailable => "cannot acquire local deployment guard",
        })?;
        verify_database_file(&path, true)?;
        Ok(Self {
            path,
            _guard: guard,
            _temporary: temporary,
        })
    }

    pub(crate) fn verify_database(&self) -> Result<(), &'static str> {
        verify_database_file(&self.path, false)
    }

    pub(crate) fn lock_node(&self, node_id: &str) -> Result<StorageLock, &'static str> {
        let Some(id) = node_id.strip_prefix("n-") else {
            return Err("invalid local node identity");
        };
        if id.len() != 32 || !id.bytes().all(|digit| digit.is_ascii_hexdigit()) {
            return Err("invalid local node identity");
        }
        let path = self.path.with_file_name(format!("node-{node_id}.lock"));
        if self.path == path {
            return Err("SQLite path conflicts with the node lock name");
        }
        lock_file(&path).map_err(|error| match error {
            LockError::Held => "local node lock is already held by another process",
            LockError::Unavailable => "cannot acquire local node lock",
        })
    }
}

fn file_location(path: &Path) -> Result<PathBuf, &'static str> {
    let full = std::path::absolute(path).map_err(|_| "cannot resolve SQLite path")?;
    let path = match fs::metadata(&full) {
        Ok(meta) if meta.is_file() => fs::canonicalize(full),
        Ok(_) => return Err("SQLite path must be a regular file"),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            let parent = full.parent().ok_or("SQLite path must name a file")?;
            let name = full.file_name().ok_or("SQLite path must name a file")?;
            fs::create_dir_all(parent).map_err(|_| "cannot create SQLite directory")?;
            fs::canonicalize(parent).map(|parent| parent.join(name))
        }
        Err(_) => return Err("cannot inspect SQLite file"),
    };
    path.map_err(|_| "cannot resolve SQLite path")
}

fn verify_database_file(path: &Path, allow_missing: bool) -> Result<(), &'static str> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => metadata,
        Ok(_) => return Err("SQLite path must name a regular file after normalization"),
        Err(error) if allow_missing && error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err("cannot inspect SQLite file"),
    };
    // A hard link could put one database under a different directory's deployment guard.
    let links = link_count(path, &metadata).map_err(|_| "cannot verify SQLite file link count")?;
    if links != 1 {
        return Err("SQLite file must have exactly one filesystem link");
    }
    Ok(())
}

#[cfg(unix)]
fn link_count(_: &Path, metadata: &fs::Metadata) -> std::io::Result<u64> {
    use std::os::unix::fs::MetadataExt;
    Ok(metadata.nlink())
}

#[cfg(windows)]
fn link_count(path: &Path, _: &fs::Metadata) -> std::io::Result<u64> {
    let file = File::open(path)?;
    Ok(winapi_util::file::information(&file)?.number_of_links())
}

enum LockError {
    Held,
    Unavailable,
}

fn lock_file(path: &Path) -> Result<StorageLock, LockError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if !meta.is_file() => return Err(LockError::Unavailable),
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(_) => return Err(LockError::Unavailable),
    }
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_SHARE_READ: u32 = 1;
        options.share_mode(FILE_SHARE_READ);
    }
    let file = options.open(path).map_err(|error| {
        #[cfg(windows)]
        if error.raw_os_error() == Some(32) {
            // ERROR_SHARING_VIOLATION
            return LockError::Held;
        }
        let _ = error;
        LockError::Unavailable
    })?;
    #[cfg(unix)]
    match file.try_lock() {
        Ok(()) => (),
        Err(std::fs::TryLockError::WouldBlock) => return Err(LockError::Held),
        Err(_) => return Err(LockError::Unavailable),
    }
    // On Windows the file object denies other writers and deletion while held.
    Ok(StorageLock { _file: file })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    // @scenario cluster-readonly-startup@1a9d61eb7dfab1fe
    // @proves N-11 N-12
    #[test]
    fn closing_the_owner_releases_the_lock_with_a_duplicate_descriptor_open() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("test.lock");
        let lock = lock_file(&path).unwrap_or_else(|_| panic!("fixture could not lock its file"));
        // Model another thread spawning a child while still holding the lock.
        // Until exec closes its copy, the open file description is shared.
        let inherited = lock._file.try_clone().unwrap();
        assert!(matches!(lock_file(&path), Err(LockError::Held)));
        drop(lock);
        assert!(lock_file(&path).is_ok(), "the owner has finished with the file lock");
        drop(inherited);
    }
}
