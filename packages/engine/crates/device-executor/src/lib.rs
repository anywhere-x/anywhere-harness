//! Host-side device primitives. The caller supplies paths in the device's local filesystem.

use std::fs;
use std::hash::{BuildHasher, RandomState};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

#[cfg(unix)]
mod access;
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub mod http;
// The public HTTP listener is built only where its POSIX permission and
// process facts hold. Elsewhere the same name answers with the listener's
// own refusal, so the binary routes the same way on every host. The private
// reverse channel stands on none of those facts and is the listener's own
// lane file over the listener's own Runtime on every host; a host without the
// listener serves it as a file Device and refuses a Run.
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
#[path = "http_unavailable.rs"]
pub mod http;
pub mod contract;
pub mod local_ipc;
// The one DV-29 fingerprint both bindings compute. It is compiled on every
// host: the private Local binding reaches it where the HTTP listener is not
// built. Until that binding is wired up, the module's entry points have no
// caller on hosts without the HTTP binding.
#[cfg_attr(not(any(target_os = "macos", target_os = "linux")), allow(dead_code))]
mod fingerprint;
mod strict_json;
#[cfg(test)]
mod work_files_tests;

/// One entry's kind, as `file.stat` classifies it. The file Device reports
/// these facts through `local_ipc::files`; a bare `stat` over `fs::Metadata`
/// is only what the crate's own tests exercise, so the type and its reader
/// are test-only rather than a second, unused public entry.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EntryKind {
    File,
    Directory,
    Other,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileStat {
    pub kind: EntryKind,
    /// Byte length of a regular file.
    pub size_bytes: Option<u64>,
}

/// Read filesystem metadata with the operating system permissions of the
/// current process. A blocking primitive for the crate's tests; the shipped
/// `file.stat` reads through `local_ipc::files` instead.
#[cfg(test)]
pub(crate) fn stat(path: &Path) -> io::Result<FileStat> {
    let metadata = fs::metadata(path)?;
    let kind = if metadata.is_file() {
        EntryKind::File
    } else if metadata.is_dir() {
        EntryKind::Directory
    } else {
        EntryKind::Other
    };
    Ok(FileStat {
        kind,
        size_bytes: (kind == EntryKind::File).then_some(metadata.len()),
    })
}

/// Read at most `max_bytes` bytes from `offset` in a regular file.
///
/// The caller supplies an absolute path. EOF can return fewer bytes, including
/// an empty result. The OS may reject offsets it cannot represent.
pub fn read_range(path: &Path, offset: u64, max_bytes: u64) -> io::Result<Vec<u8>> {
    let (file, _) = open_regular_file(path)?;
    read_open_range(file, offset, max_bytes)
}

fn open_regular_file(path: &Path) -> io::Result<(fs::File, fs::Metadata)> {
    require_absolute(path)?;
    // Check before opening to avoid blocking on an ordinary named pipe.
    require_regular_file(&fs::metadata(path)?)?;
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    let file = {
        use rustix::fs::{Mode, OFlags, open};
        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
        fs::File::from(open(path, flags, Mode::empty())?)
    };
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let file = fs::File::open(path)?;
    let metadata = file.metadata()?;
    require_regular_file(&metadata)?;
    Ok((file, metadata))
}

fn read_open_range(mut file: fs::File, offset: u64, max_bytes: u64) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    if max_bytes != 0 {
        file.seek(SeekFrom::Start(offset))?;
        file.take(max_bytes).read_to_end(&mut bytes)?;
    }
    Ok(bytes)
}

#[cfg(windows)]
mod windows_publication {
    use std::{fs, io::{self, Write}, path::Path};
    use anywhere_device_job_windows::file_access::{Access, Destination, Identity, ParentDirectory, rename_new, rename_over};
    use anywhere_device_job_windows::filesystem::{self, OpenKind};

    fn capture(parent: &fs::File, name: &Path) -> io::Result<Option<(Identity, Access)>> {
        Destination::open_in(parent, name)?
            .map(|destination| Ok((destination.identity()?, destination.access()?)))
            .transpose()
    }

    struct Stage {
        file: fs::File,
        published: bool,
    }

    impl Drop for Stage {
        fn drop(&mut self) {
            if !self.published {
                let _ = filesystem::remove_opened(&self.file);
            }
        }
    }

    fn stage(parent: &fs::File, destination: &str, bytes: &[u8]) -> io::Result<Stage> {
        use std::{collections::hash_map::RandomState, hash::BuildHasher};
        for _ in 0..128 {
            let nonce = RandomState::new().hash_one(std::process::id());
            let name = format!(".anywhere-write-{nonce:016x}");
            if destination.eq_ignore_ascii_case(&name) { continue; }
            let file = match filesystem::open(Some(parent), Path::new(&name), OpenKind::CreateStagedFile) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            };
            let mut stage = Stage { file, published: false };
            stage.file.write_all(bytes)?;
            return Ok(stage);
        }
        Err(io::Error::new(io::ErrorKind::AlreadyExists, "could not allocate a staging file"))
    }

    /// Publish a file that is already complete on disk, through the handle it
    /// was written with, onto `name` in `parent_path`.
    ///
    /// The destination's access policy is carried onto the staged inode, a
    /// destination that appears during publication is re-inspected rather
    /// than overwritten blindly, and the publication itself is one rename by
    /// handle: the staged object is what is published, so the target is
    /// unchanged until the rename and the rename is atomic. This is the one
    /// publication of an ordinary write and of a chunked append's `commit`;
    /// they differ only in where the complete file came from, and so in who
    /// removes it when publication fails: an ordinary write's own staging
    /// file is removed by the Stage that owns it, and a chunked append's
    /// temporary file is left to the caller, who can still abort it.
    ///
    /// The receipt closure reads the staged file before publication, so the
    /// time it reports belongs to the inode that was published and not to
    /// whatever replaces the destination later.
    fn publish_handle<T>(
        parent_path: &Path,
        name: &str,
        staged: fs::File,
        receipt: impl FnOnce(&fs::File) -> io::Result<T>,
    ) -> Result<T, super::PublishError> {
        let parent = ParentDirectory::open(parent_path)?;
        let directory = parent.file()?;
        let mut existing = capture(&directory, Path::new(name))?;
        let result = receipt(&staged)?;
        for _ in 0..8 {
            let inherited;
            let access = match existing.as_ref() {
                Some((_, access)) => access,
                None => {
                    // Derive new-file access late, after flushing the staged data.
                    inherited = Access::inherited_file(&directory)?;
                    &inherited
                }
            };
            access.apply_to(&staged)?;
            let current = capture(&directory, Path::new(name))?;
            if current != existing {
                existing = current;
                continue;
            }
            if existing.is_none() && *access != Access::inherited_file(&directory)? {
                continue;
            }
            if *access != Access::of(&staged)? {
                continue;
            }
            let published = if existing.is_some() {
                rename_over(&staged, &parent, name)
            } else {
                rename_new(&staged, &parent, name)
            };
            match published {
                Ok(()) => return Ok(result),
                Err(failure) if existing.is_none() && failure.source().kind() == io::ErrorKind::AlreadyExists => {
                    existing = capture(&directory, Path::new(name))?;
                }
                Err(failure) => return Err(super::PublishError::publication(failure.into_source())),
            }
        }
        Err(io::Error::new(io::ErrorKind::WouldBlock,
            "Device destination access changed during publication").into())
    }

    pub(super) fn publish_write<T>(
        target: &Path,
        bytes: &[u8],
        receipt: impl FnOnce(&fs::File) -> io::Result<T>,
    ) -> Result<T, super::PublishError> {
        let name = target.file_name().ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?
            .to_str().ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        let parent_path = target.parent().ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        fs::create_dir_all(parent_path)?;
        let parent = ParentDirectory::open(parent_path)?;
        let directory = parent.file()?;
        let mut staged = stage(&directory, name, bytes)?;
        staged.file.sync_all()?;
        // Publication renames by handle through a duplicate, so the Stage can
        // keep its own handle and remove the staging file if publication
        // fails; on success the file has been renamed away and the Stage
        // leaves it alone.
        let published = publish_handle(parent_path, name, staged.file.try_clone()?, receipt);
        staged.published = published.is_ok();
        published
    }

    /// Publish the caller's already-complete file onto `target` by renaming
    /// that very file (DV-52). Nothing is read back into memory and nothing is
    /// written twice: the temporary file a chunked append assembled is the
    /// object that lands at the destination. The file is left in place, still
    /// the caller's to abort, whenever publication does not succeed.
    ///
    /// `staged` is a duplicate of the handle the caller wrote the whole
    /// through. The append opened that file with every right publication
    /// needs -- DELETE for the rename by handle, WRITE_DAC to carry a
    /// destination ACL onto the file, WRITE_OWNER and READ_CONTROL to read and
    /// install owner and policy, and the synchronize and read-attributes
    /// rights every handle here carries -- so the object that is renamed is
    /// the object that was written, by identity and not merely by name, and
    /// the file is never reopened by path while the caller's handle is open.
    pub(super) fn publish_staged<T>(
        target: &Path,
        staged: fs::File,
        receipt: impl FnOnce(&fs::File) -> io::Result<T>,
    ) -> Result<T, super::PublishError> {
        let name = target.file_name().ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?
            .to_str().ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        let parent_path = target.parent().ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        fs::create_dir_all(parent_path)?;
        publish_handle(parent_path, name, staged, receipt)
    }
}

/// Publish a complete file at an absolute path resolved by the caller.
///
/// Missing parent directories are created. Replacement preserves the prior
/// access policy on each supported host.
/// A symbolic link is resolved before staging so it remains an alias of the target.
/// On hosts outside Unix and Windows, replacing an existing file returns
/// `Unsupported`; writing a new file requires filesystem hard-link support.
///
/// The shipped `file.write` publishes through [`publish_write`] with its own
/// receipt; this plain form is the crate's tests' entry.
#[cfg(test)]
pub(crate) fn write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    publish_write(path, bytes, |_| Ok(())).map_err(|failure| failure.source)
}

fn publish_write<T>(
    path: &Path,
    bytes: &[u8],
    receipt: impl FnOnce(&fs::File) -> io::Result<T>,
) -> Result<T, PublishError> {
    let target = resolve_path(path, true)?;
    #[cfg(unix)]
    {
        let (mut staged, file) = stage_file(&target, bytes)?;
        let original = access::FileAccess::capture(&staged.path, false)?
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        let receipt = receipt(&file)?;
        for _ in 0..8 {
            let existing = match access::FileAccess::capture(&target, true) {
                Ok(existing) => existing,
                Err(error) if transient_access_change(&error) => continue,
                Err(error) => return Err(error.into()),
            };
            existing
                .as_ref()
                .unwrap_or(&original)
                .apply(&file, &staged.path)?;
            file.sync_all()?;
            if existing.is_some() {
                match access::FileAccess::capture(&target, true) {
                    Ok(latest) if latest == existing => (),
                    Ok(_) => continue,
                    Err(error) if transient_access_change(&error) => continue,
                    Err(error) => return Err(error.into()),
                }
                fs::rename(&staged.path, &target).map_err(PublishError::publication)?;
                staged.cleanup = false;
                return Ok(receipt);
            }
            // A concurrent creator can introduce different access metadata.
            // Enter the replacement path only after inspecting that new entry.
            match staged.publish_exclusive(&target) {
                Ok(()) => return Ok(receipt),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(PublishError::publication(error)),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "Device destination access changed during publication",
        )
        .into())
    }
    #[cfg(windows)]
    {
        windows_publication::publish_write(&target, bytes, receipt)
    }
    #[cfg(not(any(unix, windows)))]
    {
        if existing_file(&target)?.is_some() {
            return Err(io::Error::new(io::ErrorKind::Unsupported,
                "overwriting requires preserving destination access control").into());
        }
        publish_new(&target, bytes, receipt)
    }
}
/// Publish a file that is already complete on disk at an absolute path
/// resolved by the caller, by renaming it onto `path`.
///
/// This is [`publish_write`] for the one case where the bytes are not in
/// memory: a chunked append (DV-52) has written its whole into a private
/// temporary file in the target's directory, and `commit` publishes that very
/// file. So the publication semantics are the same ones -- the target's
/// existing access policy is carried onto the published inode, a missing
/// parent is created, a concurrent creator of a new name is re-inspected
/// rather than overwritten blindly -- and only the source of the bytes differs.
/// `staged` is consumed: it is renamed away on success, and left in place
/// (still the caller's to abort) on every failure.
///
/// The receipt closure reads the staged file before publication, exactly as
/// `publish_write`'s does, so the time it reports belongs to the inode that
/// was published and not to whatever replaces the destination later.
pub(crate) fn publish_staged<T>(
    path: &Path,
    staged: &Path,
    // The handle the caller wrote the whole through. Publication carries the
    // destination's policy onto THIS inode, so the file that is renamed is the
    // file that was written, by identity and not merely by name.
    file: &fs::File,
    receipt: impl FnOnce(&fs::File) -> io::Result<T>,
) -> Result<T, PublishError> {
    let target = resolve_path(path, true)?;
    let staged = resolve_target(staged)?;
    require_same_directory(&staged, &target)?;
    #[cfg(unix)]
    {
        require_regular_file(&file.metadata()?)?;
        // The staged file is private to this account by creation. Its own
        // policy is what a new destination inherits, and an existing
        // destination's policy replaces it below.
        let original = access::FileAccess::capture(&staged, false)?
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        let receipt = receipt(file)?;
        for _ in 0..8 {
            let existing = match access::FileAccess::capture(&target, true) {
                Ok(existing) => existing,
                Err(error) if transient_access_change(&error) => continue,
                Err(error) => return Err(error.into()),
            };
            existing
                .as_ref()
                .unwrap_or(&original)
                .apply(file, &staged)?;
            file.sync_all()?;
            if existing.is_some() {
                match access::FileAccess::capture(&target, true) {
                    Ok(latest) if latest == existing => (),
                    Ok(_) => continue,
                    Err(error) if transient_access_change(&error) => continue,
                    Err(error) => return Err(error.into()),
                }
                fs::rename(&staged, &target).map_err(PublishError::publication)?;
                return Ok(receipt);
            }
            // A concurrent creator can introduce different access metadata.
            // Enter the replacement path only after inspecting that new entry.
            // `cleanup` is false: a refused rename leaves the file in place,
            // still the caller's to abort.
            let mut staged_file = StagedFile {
                path: staged.clone(),
                cleanup: false,
            };
            match staged_file.publish_exclusive(&target) {
                Ok(()) => return Ok(receipt),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(PublishError::publication(error)),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "Device destination access changed during publication",
        )
        .into())
    }
    #[cfg(windows)]
    {
        require_regular_file(&file.metadata()?)?;
        windows_publication::publish_staged(&target, file.try_clone()?, receipt)
    }
    #[cfg(not(any(unix, windows)))]
    {
        publish_staged_portable(&target, &staged, receipt)
    }
}

/// A staged file can only be published by rename within the directory it was
/// created in: a rename across filesystems is not one call, and the caller
/// that created it elsewhere has already gone wrong.
fn require_same_directory(staged: &Path, target: &Path) -> io::Result<()> {
    let (Some(staged_parent), Some(target_parent)) = (staged.parent(), target.parent()) else {
        return Err(io::ErrorKind::InvalidInput.into());
    };
    if staged_parent != target_parent {
        return Err(io::Error::new(
            io::ErrorKind::CrossesDevices,
            "a staged file is published only in its own directory",
        ));
    }
    Ok(())
}

/// The publication of an already-staged file on a host that is neither Unix
/// nor Windows. The destination's access policy is carried by the same
/// staged-inode mechanism an ordinary write uses there: the bytes are copied
/// into a new staged file next to the destination and published by the host's
/// own exclusive or replacing rename, after which the caller's file is
/// removed. This copy is the known cost of such a host: it reads the whole
/// staged file into memory, where Unix and Windows rename the file itself.
#[cfg(not(any(unix, windows)))]
fn publish_staged_portable<T>(
    target: &Path,
    staged: &Path,
    receipt: impl FnOnce(&fs::File) -> io::Result<T>,
) -> Result<T, PublishError> {
    let bytes = fs::read(staged)?;
    let result = publish_write(target, &bytes, receipt)?;
    // The copy has been published; the caller's file is now only residue.
    let _ = fs::remove_file(staged);
    Ok(result)
}

/// Resolve the real target for metadata and ordinary publication alike. A
/// nonexistent suffix survives resolution, including a dangling link's target.
fn resolve_target(path: &Path) -> io::Result<PathBuf> {
    resolve_path(path, false)
}

fn resolve_path(path: &Path, require_file_name: bool) -> io::Result<PathBuf> {
    use std::path::Component;

    require_absolute(path)?;
    let mut target = path.to_owned();
    for _ in 0..40 {
        if require_file_name {
            publication_name(&target)?;
        }
        match fs::canonicalize(&target) {
            Ok(resolved) => return Ok(resolved),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(path_resolution_error(error)),
        }
        let mut resolved = PathBuf::new();
        let mut parts = target.components();
        let mut next_target = None;
        let mut missing_ancestor = false;
        while let Some(part) = parts.next() {
            match part {
                Component::Prefix(_) | Component::RootDir => resolved.push(part.as_os_str()),
                Component::CurDir => (),
                Component::ParentDir if missing_ancestor => {
                    // POSIX must enter an ancestor before resolving `..`.
                    return Err(io::ErrorKind::NotFound.into());
                }
                Component::ParentDir => {
                    resolved.pop();
                }
                Component::Normal(name) => {
                    resolved.push(name);
                    match fs::symlink_metadata(&resolved) {
                        Ok(metadata) if metadata.is_symlink() => {
                            let link = fs::read_link(&resolved)?;
                            resolved.pop();
                            let mut next = resolved.join(link);
                            require_absolute(&next)?;
                            if !parts.as_path().as_os_str().is_empty() {
                                next.push(parts.as_path());
                            }
                            next_target = Some(next);
                            break;
                        }
                        Ok(_) => {
                            resolved = fs::canonicalize(&resolved).map_err(path_resolution_error)?
                        }
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {
                            missing_ancestor = true
                        }
                        Err(error) => return Err(path_resolution_error(error)),
                    }
                }
            }
        }
        match next_target {
            Some(next) => target = next,
            None => return Ok(resolved),
        }
    }
    Err(invalid_link_chain())
}

fn path_resolution_error(error: io::Error) -> io::Error {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    if error.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error()) {
        return invalid_link_chain();
    }
    #[cfg(windows)]
    if error.raw_os_error() == Some(1921) {
        // ERROR_CANT_RESOLVE_FILENAME
        return invalid_link_chain();
    }
    error
}

fn invalid_link_chain() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "Device path has a symbolic link loop or exceeds its link depth",
    )
}

#[cfg(unix)]
fn transient_access_change(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::NotFound
    )
}

#[cfg(not(unix))]
fn existing_file(path: &Path) -> io::Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            require_regular_file(&metadata)?;
            Ok(Some(metadata))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Publish a complete file at an absolute path without replacing any entry.
///
/// Missing parent directories are created. One atomic, non-replacing filesystem
/// call publishes the complete file, so competing creations cannot both win.
/// The shipped `file.write` publishes exclusive entries through [`publish_new`]
/// itself; this convenience form is the crate's tests' entry.
#[cfg(test)]
pub(crate) fn create_new(path: &Path, bytes: &[u8]) -> io::Result<()> {
    publish_new(path, bytes, |_| Ok(())).map_err(|failure| failure.source)
}

fn publish_new<T>(
    path: &Path,
    bytes: &[u8],
    receipt: impl FnOnce(&fs::File) -> io::Result<T>,
) -> Result<T, PublishError> {
    require_absolute(path)?;
    let name = publication_name(path)?;
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    // Resolve the parent in OS order. The final entry is never dereferenced.
    let destination = resolve_target(parent)?.join(name);
    let (mut staged, file) = stage_file(&destination, bytes)?;
    let receipt = receipt(&file)?;
    file.sync_all()?;
    drop(file);
    staged
        .publish_exclusive(&destination)
        .map_err(PublishError::publication)?;
    Ok(receipt)
}

fn publication_name(path: &Path) -> io::Result<&std::ffi::OsStr> {
    // Path::file_name strips final separators and `.`. Check the original
    // suffix before accepting it as the name of a regular-file publication.
    let last = path
        .as_os_str()
        .as_encoded_bytes()
        .rsplit(|byte| std::path::is_separator(char::from(*byte)))
        .next();
    if matches!(last, None | Some(b"" | b"." | b"..")) {
        return Err(io::ErrorKind::IsADirectory.into());
    }
    path.file_name().ok_or_else(|| io::ErrorKind::IsADirectory.into())
}

pub(crate) struct PublishError {
    pub(crate) source: io::Error,
    pub(crate) maybe_published: bool,
}

impl PublishError {
    pub(crate) fn publication(source: io::Error) -> Self {
        let maybe_published = !matches!(
            source.kind(),
            io::ErrorKind::AlreadyExists
                | io::ErrorKind::Unsupported
                | io::ErrorKind::PermissionDenied
                | io::ErrorKind::ReadOnlyFilesystem
                | io::ErrorKind::IsADirectory
                | io::ErrorKind::NotADirectory
                | io::ErrorKind::DirectoryNotEmpty
                | io::ErrorKind::CrossesDevices
        );
        Self {
            source,
            maybe_published,
        }
    }
}

impl From<io::Error> for PublishError {
    fn from(source: io::Error) -> Self {
        Self {
            source,
            maybe_published: false,
        }
    }
}

fn require_absolute(path: &Path) -> io::Result<()> {
    if path.is_absolute() {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "an absolute device path is required",
        ))
    }
}

fn require_regular_file(metadata: &fs::Metadata) -> io::Result<()> {
    if metadata.is_file() {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the device path must refer to a regular file",
        ))
    }
}

struct StagedFile {
    path: PathBuf,
    cleanup: bool,
}

impl StagedFile {
    fn publish_exclusive(&mut self, destination: &Path) -> io::Result<()> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            use rustix::fs::{CWD, RenameFlags, renameat_with};
            renameat_with(CWD, &self.path, CWD, destination, RenameFlags::NOREPLACE)?;
            self.cleanup = false;
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        fs::hard_link(&self.path, destination)?;
        Ok(())
    }
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        if self.cleanup {
            // A successful hard link has already published the destination.
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn stage_file(destination: &Path, bytes: &[u8]) -> io::Result<(StagedFile, fs::File)> {
    let (Some(parent), Some(destination_name)) = (destination.parent(), destination.file_name())
    else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a device file name is required",
        ));
    };
    fs::create_dir_all(parent)?;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // The staged handle owns the data write, DELETE publication right,
        // and WRITE_DAC needed to carry a destination ACL onto the new file.
        options.access_mode(0x4000_0000 | 0x0001_0000 | 0x0004_0000 | 0x0008_0000 | 0x0002_0000 | 0x0010_0000);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    for _ in 0..128 {
        let nonce = RandomState::new().hash_one(std::process::id());
        let name = format!(".anywhere-write-{nonce:016x}");
        if destination_name.eq_ignore_ascii_case(&name) {
            continue;
        }
        let path = parent.join(name);
        let mut file = match options.open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        };
        let staged = StagedFile {
            path,
            cleanup: true,
        };
        file.write_all(bytes)?;
        return Ok((staged, file));
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate a staging file",
    ))
}
