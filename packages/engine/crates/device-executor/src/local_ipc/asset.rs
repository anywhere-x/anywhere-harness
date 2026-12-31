//! The generic directory transfer primitives of DV-14: `asset_pack` returns
//! one directory as a byte stream, `asset_unpack` lands a byte stream on the
//! relative path the caller declares under the data root.
//!
//! The device knows one archive format, `directory-v1`, and no asset type: it
//! does not read a skill, an MCP program, a version or a manifest, and it
//! spells no layout. The path a copy lands on, its segment count and prefix
//! included, is the caller's declaration (`contracts/assets.json`); the device
//! checks only that it is a safe relative path.

use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::STANDARD};
#[cfg(unix)]
use std::os::fd::OwnedFd;
#[cfg(unix)]
use rustix::fs::{CWD, FileType};
#[cfg(windows)]
use super::tree::{OwnedFd, CWD, FileType};
use super::asset_platform as platform;
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use sha2::{Digest, Sha256};

use super::{Fault, MAX_FILE_WRITE_BYTES, files, tree};

/// The most bytes one `directory-v1` package may hold, on either path: the
/// ordinary `asset.unpack` refuses a longer `data_b64`, and a chunked
/// `asset.unpack` (DV-52) refuses the chunk that would carry its staged
/// package past this length ([`super::append`]). One number, so that the
/// segmented mode cannot become a way around the single-frame cap.
pub(super) const ARCHIVE_BYTES: usize = MAX_FILE_WRITE_BYTES;
const WORK_LIMIT: Duration = Duration::from_secs(25);
const MAX_ENTRIES: usize = 8192;
const MAX_RELATIVE_BYTES: usize = 4096;
const MAX_DEPTH: usize = 48;
/// `D`, `I`, `R`, `V` then the format version 1: the header of every
/// `directory-v1` archive (`contracts/assets.json`).
pub(super) const MAGIC: &[u8] = b"DIRV\x01";
pub(super) const KIND_DIRECTORY: u8 = 0;
pub(super) const KIND_FILE: u8 = 1;
/// The only bits a file member may carry beyond its content: the Unix
/// execute bits.
const EXECUTE_BITS: u16 = 0o111;
/// The fixed part of one member's header: kind (1) + execute bits (2) +
/// path length (4) + content length (8).
pub(super) const MEMBER_HEADER_BYTES: usize = 15;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PackParams {
    root: String,
    path: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UnpackParams {
    root: String,
    name: String,
    data_b64: String,
}

/// `asset.pack`. Without `mode` it returns the whole encoded archive and this
/// is the whole of it; with `mode` it is one step of a segmented pack (DV-52)
/// and the same state machine that serves chunked append serves it.
pub(super) fn pack(
    registry: &super::append::AppendRegistry,
    raw: &RawValue,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, Fault> {
    if let Some(result) = super::append::dispatch(registry, super::append::Target::Pack, raw, cancelled)? {
        return Ok(result);
    }
    let params: PackParams = files::parse(raw)?;
    let requested = files::target(&params.root, &params.path)?;
    let bytes = pack_directory(requested, cancelled)?;
    Ok(json!({"delivery":"inline", "byte_length":bytes.len(),
        "content_hash":format!("{:x}", Sha256::digest(&bytes)),"data_b64":STANDARD.encode(bytes)}))
}

/// Encode one directory tree as `directory-v1`. The source is looked up by
/// its own name without following a link, so a symbolic link is refused as
/// the source, exactly as one below it is refused as a member.
pub(super) fn pack_directory(requested: PathBuf, cancelled: &dyn Fn() -> bool) -> Result<Vec<u8>, Fault> {
    let deadline = Deadline::new(cancelled);
    // `files::target` may hand back a path whose final component is a link
    // or spelled through one. The parent is resolved for real, the last
    // component is not: the entry is then stat'ed without following it.
    let source = match (requested.parent(), requested.file_name()) {
        (Some(parent), Some(name)) if !parent.as_os_str().is_empty() => {
            let parent = crate::resolve_target(parent).map_err(files::file_error)?;
            parent.join(name)
        }
        _ => requested,
    };
    let facts = tree::named(CWD, &source).map_err(files::file_error)?;
    match tree::kind(&facts) {
        FileType::Directory => (),
        // A link is never followed: the archive would claim a tree the caller
        // did not name, and could change between the stat and the read.
        FileType::Symlink => return Err(invalid_archive()),
        _ => {
            return Err(Fault::failed(
                "NOT_A_DIRECTORY",
                "Device asset source must be a directory",
                false,
            ));
        }
    }
    let directory = tree::directory(CWD, &source, &facts).map_err(files::file_error)?;
    let mut pack = Pack {
        deadline,
        entries: 0,
        bytes: MAGIC.to_vec(),
    };
    pack.directory(&directory, "", 0)?;
    Ok(pack.bytes)
}

struct Pack<'a> {
    deadline: Deadline<'a>,
    entries: usize,
    bytes: Vec<u8>,
}

impl Pack<'_> {
    fn directory(&mut self, directory: &OwnedFd, prefix: &str, depth: usize) -> Result<(), Fault> {
        let mut names = Vec::new();
        for entry in tree::entries(directory).map_err(files::file_error)? {
            self.deadline.check()?;
            let entry = entry.map_err(io::Error::from).map_err(files::file_error)?;
            let Some(name) = tree::entry_name(&entry) else {
                continue;
            };
            let name = name.to_str().ok_or_else(invalid_archive)?;
            self.entries += 1;
            if self.entries > MAX_ENTRIES || depth >= MAX_DEPTH {
                return Err(archive_limit());
            }
            names.push(name.to_owned());
        }
        names.sort_unstable();
        for name in names {
            self.deadline.check()?;
            let relative = if prefix.is_empty() {
                name.clone()
            } else {
                format!("{prefix}/{name}")
            };
            member(&relative)?;
            let name = Path::new(&name);
            let stat = tree::named(directory, name).map_err(files::file_error)?;
            match tree::kind(&stat) {
                FileType::Directory => {
                    // Every directory is a member of its own, so an empty one
                    // survives the transfer.
                    self.write_header(&relative, 0, KIND_DIRECTORY, 0)?;
                    let child =
                        tree::directory(directory, name, &stat).map_err(files::file_error)?;
                    self.directory(&child, &relative, depth + 1)?;
                }
                FileType::RegularFile => {
                    let file = tree::regular(directory, name, &stat).map_err(files::file_error)?;
                    self.file(file, &relative)?;
                }
                // A symbolic link, a socket, a device or a pipe: nothing of
                // the tree is carried except directories and regular files.
                _ => return Err(invalid_archive()),
            }
        }
        Ok(())
    }

    fn file(&mut self, mut file: File, label: &str) -> Result<(), Fault> {
        let metadata = file.metadata().map_err(files::file_error)?;
        let size = usize::try_from(metadata.len()).map_err(|_| archive_limit())?;
        let executable = platform::executable(&metadata);
        self.write_header(label, size, KIND_FILE, executable)?;
        let end = self.bytes.len() + size;
        let mut chunk = [0; 64 * 1024];
        while self.bytes.len() < end {
            self.deadline.check()?;
            let limit = chunk.len().min(end - self.bytes.len());
            let count = file.read(&mut chunk[..limit]).map_err(files::file_error)?;
            if count == 0 {
                return Err(changed_asset());
            }
            self.bytes.extend_from_slice(&chunk[..count]);
        }
        if file.read(&mut chunk[..1]).map_err(files::file_error)? != 0 {
            return Err(changed_asset());
        }
        Ok(())
    }

    fn write_header(&mut self, label: &str, size: usize, kind: u8, executable: u16) -> Result<(), Fault> {
        let header_bytes = MEMBER_HEADER_BYTES + label.len();
        let remaining = ARCHIVE_BYTES.saturating_sub(self.bytes.len());
        if size > remaining.saturating_sub(header_bytes) || header_bytes > remaining {
            return Err(archive_limit());
        }
        self.bytes.push(kind);
        self.bytes.extend_from_slice(&executable.to_le_bytes());
        self.bytes
            .extend_from_slice(&(label.len() as u32).to_le_bytes());
        self.bytes.extend_from_slice(label.as_bytes());
        self.bytes.extend_from_slice(&(size as u64).to_le_bytes());
        Ok(())
    }
}

/// `asset.unpack`. Without `mode` it lands one complete package and this is
/// the whole of it; with `mode` it is one step of a chunked append (DV-52)
/// and the segmented state machine serves it.
pub(super) fn unpack(
    registry: &super::append::AppendRegistry,
    raw: &RawValue,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, Fault> {
    if let Some(result) = super::append::dispatch(registry, super::append::Target::Unpack, raw, cancelled)? {
        return Ok(result);
    }
    let params: UnpackParams = files::parse(raw)?;
    let data_root = data_root(&params.root)?;
    if params.data_b64.len() > ARCHIVE_BYTES.div_ceil(3) * 4 {
        return Err(archive_limit());
    }
    let bytes = STANDARD
        .decode(&params.data_b64)
        .map_err(|_| invalid_archive())?;
    if bytes.len() > ARCHIVE_BYTES {
        return Err(archive_limit());
    }
    publish_package(&bytes, data_root, &params.name, cancelled)
}

/// The data root of an unpack: the caller's absolute path, the base every
/// relative path of the call is resolved from. It is taken as spelled: the
/// copy's destination is declared below it and never replaces or extends its
/// own final component.
fn data_root(root: &str) -> Result<&Path, Fault> {
    let data_root = Path::new(root);
    if !data_root.is_absolute() || root.contains('\0') {
        return Err(files::invalid("Local work root must be an absolute device path"));
    }
    Ok(data_root)
}

/// The absolute path a copy is published to: the safe relative `name` below
/// the data root. The name is checked for safety and nothing else (DV-14).
pub(super) fn destination(name: &str) -> Result<PathBuf, Fault> {
    Ok(relative(name)?)
}

/// The real directory a copy at `name` is published into, created when it
/// does not exist yet by the same rule the publication itself follows: the
/// data root, then every component down to the destination's parent, each one
/// private to this account.
///
/// A chunked append (DV-52) opens its temporary file in this directory, and it
/// must be THIS directory made THIS way: a `begin` that created the namespace
/// with the account's default access would publish copies whose ancestors are
/// open to other accounts, where the ordinary path makes them private. So both
/// paths call this one function and neither has a namespace of its own.
pub(super) fn publication_directory(
    data_root: &Path,
    name: &str,
    cancelled: &dyn Fn() -> bool,
) -> Result<PathBuf, Fault> {
    let destination = relative(name)?;
    let deadline = Deadline::new(cancelled);
    let (parent, leaf) = split(&destination)?;
    if leaf.as_os_str().is_empty() {
        return Err(invalid_archive());
    }
    fs::create_dir_all(data_root).map_err(files::file_error)?;
    let data_root = crate::resolve_target(data_root).map_err(files::file_error)?;
    let data_root_fd = open_directory_at(CWD, &data_root)?;
    let _namespace = namespace_directory(&data_root_fd, parent, &deadline)?;
    // The canonical spelling of the parent, as the receipt's path spells it.
    fs::canonicalize(data_root.join(parent)).map_err(files::file_error)
}

/// Publish one complete `directory-v1` package at `name` under `data_root`:
/// validate the whole stream, write it into a private staging directory beside
/// the destination, and publish with one rename. This is the one publication
/// of `asset.unpack`; the ordinary path hands it the bytes it just decoded and
/// a chunked `commit` hands it the bytes it just checked (DV-52), so both
/// publish through the same code and return the same receipt.
pub(super) fn publish_package(
    bytes: &[u8],
    data_root: &Path,
    name: &str,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, Fault> {
    // `name` is the complete relative path under the data root the copy is
    // published to, as the caller declares it. The device checks that it is a
    // safe relative path and nothing else: no prefix, no segment count and no
    // reserved name (DV-14).
    let destination = relative(name)?;
    let deadline = Deadline::new(cancelled);
    // The whole stream is validated before anything is written.
    let plan = Plan::parse(bytes, &deadline)?;

    deadline.check()?;
    // The data root is created when it does not exist yet: a product may name
    // a root on a fresh machine, and the copy is the first thing written
    // there. Everything below it down to the destination's parent is created
    // by `namespace_directory`; the destination itself is only ever created
    // by the one publication rename.
    fs::create_dir_all(data_root).map_err(files::file_error)?;
    let data_root = crate::resolve_target(data_root).map_err(files::file_error)?;
    // The staging tree is written next to the destination, in the directory
    // it is published into, so publication is one rename on the same
    // filesystem.
    let (parent, leaf) = split(&destination)?;
    let parent_path = data_root.join(parent);
    let data_root_fd = open_directory_at(CWD, &data_root)?;
    let parent = namespace_directory(&data_root_fd, parent, &deadline)?;
    let parent_actual = fs::canonicalize(&parent_path).map_err(files::file_error)?;
    let published_path = parent_actual.join(leaf);
    let final_path = files::wire_path(&published_path)?;
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).map_err(|_| {
        Fault::failed(
            "DEVICE_UNAVAILABLE",
            "Device could not allocate an asset staging name",
            false,
        )
    })?;
    let stage = Stage::create(&parent, format!(".staging-{:032x}", u128::from_be_bytes(nonce)))?;
    for path in plan.directories {
        deadline.check()?;
        let (parent, name) = split(&path)?;
        let parent = stage_dir(&stage.fd, parent)?;
        platform::mkdir(&parent, name).map_err(asset_entry_error)?;
    }
    for (path, content, executable) in plan.files {
        deadline.check()?;
        let (parent, name) = split(Path::new(path))?;
        let directory = stage_dir(&stage.fd, parent)?;
        write_entry(&directory, name, content, executable)?;
    }
    deadline.check()?;
    let by_name = tree::named(CWD, &parent_actual).map_err(files::file_error)?;
    let on_handle = platform::stat(&parent)
        .map_err(io::Error::from)
        .map_err(files::file_error)?;
    if !tree::same_entry(&by_name, &on_handle) {
        return Err(changed_asset());
    }
    // Rename the complete tree onto the declared path. When that path
    // already exists nothing is renamed and nothing inside the existing
    // directory is written: the staging tree is discarded (by `Stage`'s drop)
    // and the existing directory is handed back. Same path means same
    // content is the producer's obligation; the device does not compare.
    stage.publish(leaf)?;
    Ok(json!({"path":final_path, "content_hash":format!("{:x}", Sha256::digest(bytes))}))
}

struct Plan<'a> {
    directories: BTreeSet<PathBuf>,
    files: Vec<(&'a str, &'a [u8], u16)>,
}

impl<'a> Plan<'a> {
    /// Decode every member of a `directory-v1` archive, refusing a stream
    /// that is truncated, that carries an unsafe, repeated or conflicting
    /// member path, or a member that is not a directory or a regular file.
    fn parse(mut bytes: &'a [u8], deadline: &Deadline<'_>) -> Result<Self, Fault> {
        bytes = bytes.strip_prefix(MAGIC).ok_or_else(invalid_archive)?;
        let mut directories = BTreeSet::new();
        let mut explicit = BTreeSet::new();
        let mut files = BTreeSet::new();
        let mut members = Vec::new();
        while !bytes.is_empty() {
            deadline.check()?;
            let kind = take_integer::<1>(&mut bytes)?[0];
            let executable = u16::from_le_bytes(take_integer::<2>(&mut bytes)?);
            let path_size = u32::from_le_bytes(take_integer::<4>(&mut bytes)?) as usize;
            let path_bytes = take(&mut bytes, path_size)?;
            let label = std::str::from_utf8(path_bytes).map_err(|_| invalid_archive())?;
            let path = member(label)?;
            let size = u64::from_le_bytes(take_integer::<8>(&mut bytes)?);
            let size = usize::try_from(size).map_err(|_| invalid_archive())?;
            let content = take(&mut bytes, size)?;
            match (kind, executable, size) {
                (KIND_DIRECTORY, 0, 0) if !files.contains(&path) && explicit.insert(path.clone()) => {
                    directories.insert(path.clone());
                }
                (KIND_FILE, bits, _) if bits & !EXECUTE_BITS == 0 && !directories.contains(&path)
                    && files.insert(path.clone()) =>
                {
                    members.push((label, content, executable));
                }
                _ => return Err(invalid_archive()),
            }
            // Every ancestor is a directory of the tree. One that is already
            // a file is a file/directory conflict.
            for ancestor in path
                .ancestors()
                .skip(1)
                .take_while(|part| !part.as_os_str().is_empty())
            {
                if files.contains(ancestor) {
                    return Err(invalid_archive());
                }
                directories.insert(ancestor.to_owned());
            }
            if directories.len() + files.len() > MAX_ENTRIES {
                return Err(archive_limit());
            }
        }
        // A directory the tree implies through a member's path need not also
        // have a member of its own: the contract lists what is refused — a
        // repeated member, and a path that is both a file and a directory —
        // and a directory stated only by its children is neither. An empty
        // directory, which has no other evidence, is the one that must be
        // stated.
        Ok(Self {
            directories,
            files: members,
        })
    }
}

/// A member path or destination path as the device admits it: a nonempty
/// relative path of nonempty segments, none of them `.` or `..`, with no
/// separator ambiguity. This is the whole of the device's path knowledge.
fn relative(text: &str) -> Result<PathBuf, Fault> {
    if text.is_empty() || text.len() > MAX_RELATIVE_BYTES || text.contains(['\\', ':', '\0']) {
        return Err(invalid_archive());
    }
    let mut relative = PathBuf::new();
    for (index, part) in text.split('/').enumerate() {
        if index >= MAX_DEPTH || part.len() > 255 || matches!(part, "" | "." | "..") {
            return Err(invalid_archive());
        }
        relative.push(part);
    }
    Ok(relative)
}

fn member(text: &str) -> Result<PathBuf, Fault> {
    relative(text)
}

fn take_integer<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N], Fault> {
    let (value, tail) = bytes.split_first_chunk().ok_or_else(invalid_archive)?;
    *bytes = tail;
    Ok(*value)
}

fn take<'a>(bytes: &mut &'a [u8], size: usize) -> Result<&'a [u8], Fault> {
    let (value, tail) = bytes.split_at_checked(size).ok_or_else(invalid_archive)?;
    *bytes = tail;
    Ok(value)
}

fn split(path: &Path) -> Result<(&Path, &Path), Fault> {
    path.parent()
        .zip(path.file_name().map(Path::new))
        .ok_or_else(invalid_archive)
}

fn open_directory_at(parent: impl tree::AsFd, path: &Path) -> Result<OwnedFd, Fault> {
    platform::open_directory(parent, path).map_err(files::file_error)
}

/// Open the directory `path` below `root`, creating the missing components.
/// Each one is private to this account.
fn namespace_directory(
    root: &OwnedFd,
    path: &Path,
    deadline: &Deadline<'_>,
) -> Result<OwnedFd, Fault> {
    let mut parent = root.try_clone().map_err(files::file_error)?;
    for component in path.components() {
        deadline.check()?;
        let name = Path::new(component.as_os_str());
        match platform::mkdir(&parent, name) {
            Ok(()) => (),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
            Err(error) => return Err(files::file_error(error)),
        }
        parent = open_directory_at(&parent, name)?;
    }
    Ok(parent)
}

fn stage_dir(root: &OwnedFd, path: &Path) -> Result<OwnedFd, Fault> {
    let mut directory = root.try_clone().map_err(files::file_error)?;
    for name in path.components() {
        directory = open_directory_at(&directory, Path::new(name.as_os_str()))?;
    }
    Ok(directory)
}

fn write_entry(parent: &OwnedFd, name: &Path, bytes: &[u8], executable: u16) -> Result<(), Fault> {
    platform::write_entry(parent, name, bytes, executable).map_err(asset_entry_error)
}

fn asset_entry_error(error: io::Error) -> Fault {
    if error.kind() == io::ErrorKind::AlreadyExists {
        return invalid_archive();
    }
    files::file_error(error.into())
}

struct Stage<'a> {
    parent: &'a OwnedFd,
    name: PathBuf,
    fd: OwnedFd,
    published: bool,
}

impl<'a> Stage<'a> {
    fn create(parent: &'a OwnedFd, name: String) -> Result<Self, Fault> {
        let name = PathBuf::from(name);
        platform::mkdir(parent, &name)
            .map_err(io::Error::from)
            .map_err(files::file_error)?;
        let fd = open_directory_at(parent, &name)?;
        Ok(Self {
            parent,
            name,
            fd,
            published: false,
        })
    }

    fn verify(&self) -> io::Result<()> {
        let named = tree::named(self.parent, &self.name)?;
        let opened = platform::stat(&self.fd)?;
        if tree::same_entry(&named, &opened)
            && platform::private(&self.fd)?
        {
            Ok(())
        } else {
            Err(io::ErrorKind::PermissionDenied.into())
        }
    }

    /// Publish the complete staging tree as `name` beside it, or, when `name`
    /// already exists, leave that entry untouched and report it. On either
    /// outcome the staging tree is gone when this returns: renamed away, or
    /// removed by the drop that follows a refused rename.
    fn publish(mut self, name: &Path) -> Result<(), Fault> {
        self.verify().map_err(files::file_error)?;
        if let Err(error) = platform::publish(self.parent, &self.name, &self.fd, name) {
            if error.kind() == io::ErrorKind::AlreadyExists {
                // An existing destination is reused only when it is a real
                // directory this account published. A regular file or a
                // symbolic link in the way is "not a directory"; a directory
                // that is not private to this account is not this device's
                // copy. Either way the occupant is left untouched.
                let existing = match tree::named(self.parent, name) {
                    Ok(existing) => existing,
                    Err(error) => return Err(files::file_error(error)),
                };
                if tree::kind(&existing) != FileType::Directory {
                    return Err(not_a_directory());
                }
                let existing = tree::directory(self.parent, name, &existing).map_err(files::file_error)?;
                if !platform::private(&existing).map_err(files::file_error)? {
                    return Err(Fault::failed(
                        "PERMISSION_DENIED",
                        "Device asset destination is not private to this account",
                        false,
                    ));
                }
                return Ok(());
            }
            let failure = crate::PublishError::publication(error.into());
            if failure.maybe_published {
                return Err(Fault::failed(
                    "RESULT_UNKNOWN",
                    "Device asset publication is unconfirmed",
                    true,
                ));
            }
            return Err(files::file_error(failure.source));
        }
        self.published = true;
        Ok(())
    }
}

/// The declared destination is occupied by something that is not a directory
/// at all — a regular file or a symbolic link. Nothing is renamed over it,
/// and it is never handed back as a copy.
fn not_a_directory() -> Fault {
    Fault::failed(
        "NOT_A_DIRECTORY",
        "Device asset destination is not a directory",
        false,
    )
}

impl Drop for Stage<'_> {
    fn drop(&mut self) {
        if self.published || self.verify().is_err() {
            return;
        }
        remove_contents(&self.fd, 0);
        if self.verify().is_ok() {
            let _ = platform::remove(self.parent, &self.name, true);
        }
    }
}

fn remove_contents(directory: &OwnedFd, depth: usize) {
    if depth > MAX_DEPTH {
        return;
    }
    let Ok(entries) = tree::entries(directory) else {
        return;
    };
    for entry in entries.flatten().take(MAX_ENTRIES + 2) {
        let Some(name) = tree::entry_name(&entry) else {
            continue;
        };
        let name = Path::new(name);
        match open_directory_at(directory, name) {
            Ok(child) => {
                remove_contents(&child, depth + 1);
                let _ = platform::remove(directory, name, true);
            }
            Err(_) => {
                let _ = platform::remove(directory, name, false);
            }
        }
    }
}

struct Deadline<'a> {
    until: Instant,
    cancelled: &'a dyn Fn() -> bool,
}

impl<'a> Deadline<'a> {
    fn new(cancelled: &'a dyn Fn() -> bool) -> Self {
        Self {
            until: Instant::now() + WORK_LIMIT,
            cancelled,
        }
    }
    fn check(&self) -> Result<(), Fault> {
        if (self.cancelled)() || Instant::now() >= self.until {
            return Err(archive_limit());
        }
        Ok(())
    }
}

fn invalid_archive() -> Fault {
    files::invalid("Invalid Device asset name, member, or archive encoding")
}

/// The refusal of a package past [`ARCHIVE_BYTES`], on either path: the
/// ordinary `asset.unpack` refusing a longer `data_b64`, and a chunked
/// `asset.unpack` refusing the chunk that would carry its staged package past
/// the same length ([`super::append`]). One function, so the two paths cannot
/// drift apart in code or wording.
pub(super) fn archive_limit() -> Fault {
    Fault::rejected(
        "RESOURCE_EXHAUSTED",
        "Device asset exceeds its byte, entry or execution budget",
    )
}

fn changed_asset() -> Fault {
    Fault::failed(
        "FILE_CONFLICT",
        "Device asset changed during the operation",
        false,
    )
}
