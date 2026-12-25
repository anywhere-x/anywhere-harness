use std::{
    fs, io,
    path::{Path, PathBuf},
};

use serde_json::{Value, json};

use super::{Fault, files};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExecFileMutation {
    root: String,
    file_mutation: Action,
}

#[derive(serde::Deserialize)]
#[serde(tag = "action", rename_all = "lowercase", deny_unknown_fields)]
enum Action {
    Mkdir { path: String },
    Delete { path: String },
    Unlink { path: String },
    Move { from: String, to: String, overwrite: bool },
}

impl ExecFileMutation {
    pub(crate) fn grant(&self) -> &'static str {
        match self.file_mutation {
            Action::Mkdir { .. } => "file.mkdir",
            Action::Delete { .. } | Action::Unlink { .. } => "file.delete",
            Action::Move { .. } => "file.move",
        }
    }

    pub(crate) fn execute(self) -> Result<Value, Fault> {
        let root = &self.root;
        match self.file_mutation {
            Action::Mkdir { path } => mkdir_at(root, &path),
            Action::Delete { path } => delete_at(root, &path),
            Action::Unlink { path } => {
                let target = entry_target(root, &path)?;
                if !fs::symlink_metadata(&target).map_err(files::file_error)?.is_file() {
                    return Err(Fault::failed("NOT_A_FILE", "Expected a regular file", false));
                }
                fs::remove_file(target)
                    .map_err(|error| atomic_failure(error, "File deletion is unconfirmed"))?;
                Ok(json!({"deleted":true}))
            }
            Action::Move { from, to, overwrite } => move_at(root, &from, &to, overwrite),
        }
    }
}

fn mkdir_at(root: &str, name: &str) -> Result<Value, Fault> {
    let path = files::target(root, name)?;
    if path
        .components()
        .any(|part| part == std::path::Component::ParentDir)
    {
        crate::resolve_target(&path).map_err(files::file_error)?;
    }
    create_directories(&path)?;
    Ok(json!({"ok": true}))
}

fn delete_at(root: &str, name: &str) -> Result<Value, Fault> {
    let path = entry_target(root, name)?;
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(json!({"deleted": false}));
        }
        Err(error) => return Err(files::file_error(error)),
    };
    let file_type = metadata.file_type();
    if file_type.is_dir() && !file_type.is_symlink() {
        // The standard library recursively removes entries without following
        // their symlinks. A failure may leave a partially deleted tree.
        fs::remove_dir_all(&path)
            .map_err(|_| uncertain("Local directory deletion is unconfirmed"))?;
    } else {
        unlink_entry(&path, file_type)
            .map_err(|error| atomic_failure(error, "Local file deletion is unconfirmed"))?;
    }
    Ok(json!({"deleted": true}))
}

fn move_at(root: &str, from: &str, to: &str, overwrite: bool) -> Result<Value, Fault> {
    #[cfg(unix)]
    use rustix::fs::{CWD, RenameFlags, renameat_with};

    let source = entry_target(root, from)?;
    let destination = entry_target(root, to)?;
    // A move acts on two entries. The caller can explicitly create a missing
    // destination parent with file.mkdir before requesting a move.
    #[cfg(windows)]
    let moved = anywhere_device_job_windows::filesystem::move_entry(&source, &destination, overwrite);
    #[cfg(unix)]
    let moved = if overwrite {
        fs::rename(source, destination)
    } else {
        // The OS decides whether the destination is available as part of the
        // atomic rename. A competing writer cannot turn a check into an overwrite.
        renameat_with(CWD, source, CWD, destination, RenameFlags::NOREPLACE)
            .map_err(io::Error::from)
    };
    moved.map_err(|error| match error.kind() {
        io::ErrorKind::CrossesDevices => Fault::failed(
            "CROSS_DEVICE_MOVE_UNSUPPORTED",
            "Local move cannot cross filesystems",
            false,
        ),
        io::ErrorKind::Unsupported => {
            files::unsupported("Atomic Local move is unavailable on this filesystem")
        }
        _ => atomic_failure(error, "Local move result is unconfirmed"),
    })?;
    Ok(json!({"ok": true}))
}

fn create_directories(path: &Path) -> Result<(), Fault> {
    let mut missing = Vec::new();
    let mut ancestor = path;
    while !directory_exists(ancestor)? {
        missing.push(ancestor);
        ancestor = ancestor.parent().ok_or_else(invalid_entry)?;
    }
    let mut created = false;
    for directory in missing.into_iter().rev() {
        match fs::create_dir(directory) {
            Ok(()) => created = true,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                match directory_exists(directory) {
                    Ok(true) => continue,
                    result if !created => return result.and(Err(path_exists())),
                    _ => return Err(uncertain("Local directory creation partially completed")),
                }
            }
            Err(_) if created => {
                return Err(uncertain("Local directory creation partially completed"));
            }
            Err(error) => {
                return Err(atomic_failure(
                    error,
                    "Local directory creation is unconfirmed",
                ));
            }
        }
    }
    Ok(())
}

fn directory_exists(path: &Path) -> Result<bool, Fault> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(true),
        Ok(metadata) if metadata.is_symlink() => match fs::metadata(path) {
            Ok(target) if target.is_dir() => Ok(true),
            Ok(_) => Err(path_exists()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Err(path_exists()),
            Err(error) => Err(files::file_error(error)),
        },
        Ok(_) => Err(path_exists()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(files::file_error(error)),
    }
}

fn entry_target(root: &str, path: &str) -> Result<PathBuf, Fault> {
    let absolute = files::target(root, path)?;
    // Strip trailing separators before no-follow operations. A trailing slash
    // can make the OS dereference a symlink instead of operating on the entry.
    let entry: PathBuf = absolute.components().collect();
    if !matches!(
        entry.components().next_back(),
        Some(std::path::Component::Normal(_))
    ) {
        return Err(invalid_entry());
    }
    Ok(entry)
}

fn unlink_entry(path: &Path, file_type: fs::FileType) -> io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileTypeExt;
        if file_type.is_symlink_dir() {
            return fs::remove_dir(path);
        }
    }
    let _ = file_type;
    fs::remove_file(path)
}

fn atomic_failure(error: io::Error, detail: &'static str) -> Fault {
    use io::ErrorKind::{
        AlreadyExists, DirectoryNotEmpty, InvalidInput, IsADirectory, NotADirectory, NotFound,
        PermissionDenied, ReadOnlyFilesystem, Unsupported,
    };
    match error.kind() {
        AlreadyExists | DirectoryNotEmpty | InvalidInput | IsADirectory | NotADirectory
        | NotFound | PermissionDenied | ReadOnlyFilesystem | Unsupported => {
            files::file_error(error)
        }
        _ => uncertain(detail),
    }
}

fn uncertain(detail: &'static str) -> Fault {
    Fault::failed("RESULT_UNKNOWN", detail, true)
}

fn path_exists() -> Fault {
    Fault::failed(
        "PATH_EXISTS",
        "Local directory name is already occupied",
        false,
    )
}

fn invalid_entry() -> Fault {
    files::invalid("Local mutation requires a named filesystem entry")
}

#[test]
fn unlink_only_removes_one_regular_file() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let remove = |path| serde_json::from_value::<ExecFileMutation>(json!({
        "root":root, "file_mutation":{"action":"unlink","path":path}
    })).unwrap().execute();
    fs::create_dir(root.join("folder")).unwrap();
    fs::write(root.join("folder/note"), b"keep").unwrap();
    assert!(remove("folder").is_err());
    #[cfg(unix)] {
        std::os::unix::fs::symlink("folder/note", root.join("link")).unwrap();
        assert!(remove("link").is_err());
        assert!(root.join("link").is_symlink());
    }
    assert_eq!(fs::read(root.join("folder/note")).unwrap(), b"keep");
    assert_eq!(remove("folder/note").ok(), Some(json!({"deleted":true})));
    assert!(!root.join("folder/note").exists());
}
