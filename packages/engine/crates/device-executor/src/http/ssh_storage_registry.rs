//! Read-only view of the Runtime storage registry, for the SSH
//! dual-transport listener.
//!
//! The ordinary SSH product starts one HTTPS Runtime per registered device.
//! Each keeps its CA, private key and identity material under
//! `<data root>/.anywhere-device-runtime`, and records that data root in one
//! systemd-style unit file inside a registry directory the host names. A
//! command — foreground, background or a terminal — must not run in, write
//! its process logs into, or receive as a writable sandbox root any of
//! those storage directories, nor the registry that names them.
//!
//! Everything read here is *declared by files this account wrote*; nothing
//! is guessed from the executable's location or the account's home. Every
//! record is verified before it is believed: the registry directory must
//! be this account's own and writable by no one else, every unit must be an
//! owner-private ordinary file with a single hard link, and the data root a
//! unit names must be an ordinary directory tree clear of the system trees.
//! One record that fails any check refuses the whole read: a registry that
//! cannot be verified protects nothing, so the launch that asked is refused
//! instead (DV-28: a host's declared limit is an independent boundary no
//! approval crosses).
//!
//! The read is repeated for every launch, so a Runtime registered while
//! this Device serves is protected from its first moment. File primitives
//! are not touched at all (DV-34): they keep the system account's
//! permissions.

use std::{
    ffi::OsStr,
    io::{self, Read},
    os::{fd::AsFd, unix::ffi::OsStrExt},
    path::{Component, Path, PathBuf},
    sync::OnceLock,
};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use regex::Regex;
use rustix::{
    fs::{AtFlags, CWD, FileType, Mode, OFlags, Stat, fstat, openat, statat},
    io::Errno,
};

use super::StartupError;
use crate::local_ipc::Fault;

/// Entries the registry directory may hold, counted before any is read.
/// Beyond this the directory is not something this reader enumerates.
const MAX_ENTRIES: usize = 1024;
/// Managed units the registry may name.
const MAX_SERVICES: usize = 256;
/// Upper bound of one unit file. It holds one declaration line, never
/// material; a larger file is not something this reader reads.
const MAX_SERVICE_BYTES: u64 = 65_536;
/// The directory a data root keeps its Runtime storage in.
pub(super) const STORAGE_NAME: &str = ".anywhere-device-runtime";
/// The declaration line's prefix, matched at the start of a line.
const MARKER: &str = "# AnywhereDataRoot=";
/// Trees a declared data root may neither contain nor lie inside of.
const CRITICAL: &[&str] = &["/proc", "/sys", "/dev", "/run"];

/// The directory flags the registry is opened with: read-only, a directory,
/// never through a link, and not inherited by a command.
const DIRECTORY_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);
/// The unit flags: an ordinary file, never through a link, and never a
/// pipe the read could block on.
const UNIT_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK)
    .union(OFlags::CLOEXEC);

/// The one refusal every failed read gives. It names neither a path nor a
/// record: the caller learns the registry could not be verified, never what
/// it held. The wording is the launch admission's own, so a refused launch
/// reads the same whether a static or a registered tree refused it.
const DENIED: &str = "Path is outside device scope";

/// The one error a failed read yields. Nothing about *why* leaves this
/// module, so no path, owner or record is ever echoed back.
#[derive(Debug)]
struct Verify;

impl From<io::Error> for Verify {
    fn from(_: io::Error) -> Self {
        Self
    }
}

impl From<Errno> for Verify {
    fn from(_: Errno) -> Self {
        Self
    }
}

/// Whether any component of `target` is the Runtime storage directory.
///
/// macOS compares case-insensitively, as its default file system resolves
/// names; Linux compares exactly. A command path that passes *through* a
/// storage directory — even one that links back out — reaches the storage
/// on the way, so the launch admission refuses any path with such a
/// component, resolved or not.
pub(super) fn has_runtime_storage_component(target: &Path) -> bool {
    target.components().any(|part| match part {
        Component::Normal(name) => is_storage_name(name),
        _ => false,
    })
}

#[cfg(target_os = "macos")]
fn is_storage_name(name: &OsStr) -> bool {
    name.to_string_lossy().eq_ignore_ascii_case(STORAGE_NAME)
}

#[cfg(not(target_os = "macos"))]
fn is_storage_name(name: &OsStr) -> bool {
    name.as_bytes() == STORAGE_NAME.as_bytes()
}

/// A read-only view pinned to the registry directory trusted at start-up.
///
/// Created once, before any socket exists, by [`StorageRegistry::capture`].
/// Every [`StorageRegistry::denied_roots`] re-reads the directory, so a unit
/// registered later is honoured by the next launch without a restart.
pub(super) struct StorageRegistry {
    /// The registry directory exactly as the host declared it: absolute,
    /// already canonical, and never through a storage directory.
    directory: PathBuf,
    /// The account the Device runs as. Every directory and unit must belong
    /// to it alone.
    uid: u32,
    /// The registry directory's identity, pinned the first time it is seen
    /// and verified. `None` while the directory has not been created yet.
    identity: Option<Stat>,
}

impl StorageRegistry {
    /// Trust the registry directory the host named, once, at start-up.
    ///
    /// `directory` must be an absolute, canonical path, clear of the
    /// storage name. A directory that exists must be this account's own
    /// and writable by no one else, with every ancestor an ordinary
    /// directory; one that does not exist yet is accepted with its
    /// existing ancestors checked the same way, because the host may create
    /// the registry after the Device starts. Anything else refuses the
    /// start, so the listener never runs on a registry it cannot read
    /// safely.
    pub(super) fn capture(directory: &Path) -> Result<Self, StartupError> {
        if !canonical_spelling(directory) || has_runtime_storage_component(directory) {
            return Err(StartupError::RunProfile);
        }
        let uid = rustix::process::geteuid().as_raw();
        let identity =
            trusted_directory(directory, uid, true).map_err(|_| StartupError::RunProfile)?;
        Ok(Self {
            directory: directory.to_owned(),
            uid,
            identity,
        })
    }

    /// The storage directories the registry currently names, sorted and
    /// without duplicates. With `include_registry` the registry directory
    /// itself comes first whenever it exists — an existing registry is
    /// protected even before any unit names a storage directory.
    ///
    /// The whole registry is read and verified again on every call. While
    /// the directory does not exist the answer is empty; the moment it
    /// appears it is verified in full and its identity pinned, and a
    /// directory that is later replaced, removed, or made unsafe refuses
    /// the read rather than answering from what was read before.
    pub(super) fn denied_roots(&mut self, include_registry: bool) -> Result<Vec<PathBuf>, Fault> {
        let (mut denied, present) = self
            .read()
            .map_err(|_| Fault::rejected("PERMISSION_DENIED", DENIED))?;
        if include_registry && present {
            denied.insert(0, self.directory.clone());
        }
        Ok(denied)
    }

    /// One verified read of the registry directory, answering whether the
    /// directory exists alongside the storage directories it names.
    fn read(&mut self) -> Result<(Vec<PathBuf>, bool), Verify> {
        let Some(before) = trusted_directory(&self.directory, self.uid, true)? else {
            // Not there yet. A directory pinned earlier that is gone now was
            // removed out from under the Device: refuse.
            if self.identity.is_some() {
                return Err(Verify);
            }
            return Ok((Vec::new(), false));
        };
        if self
            .identity
            .is_some_and(|pinned| !same_entry(&pinned, &before))
        {
            return Err(Verify);
        }
        // Open without following a link, so the entries read below belong
        // to the directory just verified and to no other, whatever happens
        // to its pathname meanwhile.
        let handle = openat(CWD, &*self.directory, DIRECTORY_FLAGS, Mode::empty())?;
        if !same_version(&before, &fstat(&handle)?) {
            return Err(Verify);
        }
        // Pin only once the opened handle is known to be the verified
        // directory: an unverified directory never becomes the reference.
        if self.identity.is_none() {
            self.identity = Some(before);
        }
        let mut units = Vec::new();
        let mut total = 0usize;
        for entry in rustix::fs::Dir::read_from(&handle)? {
            let entry = entry?;
            let Some(name) = entry_name(&entry) else {
                continue;
            };
            total += 1;
            if total > MAX_ENTRIES || (managed_service(name) && units.len() == MAX_SERVICES) {
                return Err(Verify);
            }
            if managed_service(name) {
                units.push(name.to_owned());
            }
        }
        let mut roots = Vec::new();
        for name in &units {
            if let Some(root) = self.read_unit(&handle, name)?
                && !roots.contains(&root)
            {
                roots.push(root);
            }
        }
        let mut denied = Vec::with_capacity(roots.len());
        for root in &roots {
            self.verify_data_root(root)?;
            denied.push(root.join(STORAGE_NAME));
        }
        // The directory was read through to the end; the answer is given
        // only if it is still the same directory, unchanged.
        let after = trusted_directory(&self.directory, self.uid, false)?.ok_or(Verify)?;
        if !same_version(&before, &after) || !same_version(&before, &fstat(&handle)?) {
            return Err(Verify);
        }
        denied.sort();
        Ok((denied, true))
    }

    /// One unit file, read through the verified directory handle. Returns
    /// the data root it declares, or `None` for a legacy unit without a
    /// declaration. Every fact is checked twice — before the open, on the
    /// descriptor, and after the read — so a unit swapped while it is read
    /// is never trusted.
    fn read_unit(&self, directory: &impl AsFd, name: &OsStr) -> Result<Option<PathBuf>, Verify> {
        let before = statat(directory, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if !is_regular(&before)
            || before.st_uid != self.uid
            || before.st_mode & 0o077 != 0
            || before.st_nlink != 1
            || before.st_size <= 0
            || before.st_size as u64 > MAX_SERVICE_BYTES
        {
            return Err(Verify);
        }
        let handle = openat(directory, name, UNIT_FLAGS, Mode::empty())?;
        let mut file = std::fs::File::from(handle);
        if !same_version(&before, &fstat(&file)?) {
            return Err(Verify);
        }
        let mut bytes = Vec::with_capacity(before.st_size as usize + 1);
        (&mut file).take(MAX_SERVICE_BYTES + 1).read_to_end(&mut bytes)?;
        // Exactly the length seen before the open: a unit that grew past
        // its bound, or shrank, is not the unit that was checked.
        if bytes.len() as u64 != before.st_size as u64
            || !same_version(&before, &fstat(&file)?)
            || !same_version(
                &before,
                &statat(directory, name, AtFlags::SYMLINK_NOFOLLOW)?,
            )
        {
            return Err(Verify);
        }
        declared_root(&bytes)
    }

    /// A data root a unit declares. The ancestors need only be ordinary
    /// directories — the server controls permissions on the selected data
    /// root — but the root may neither contain nor lie inside the registry
    /// or a system tree, and its storage directory, when it exists, must be
    /// this account's own and writable by no one else.
    fn verify_data_root(&self, root: &Path) -> Result<(), Verify> {
        let mut critical = CRITICAL
            .iter()
            .map(Path::new)
            .chain(std::iter::once(self.directory.as_path()));
        if critical.any(|tree| contains(tree, root) || contains(root, tree)) {
            return Err(Verify);
        }
        physical_directory(root, false)?;
        let storage = root.join(STORAGE_NAME);
        match statat(CWD, &storage, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => {
                if !is_directory(&stat)
                    || stat.st_uid != self.uid
                    || stat.st_mode & 0o022 != 0
                    || std::fs::canonicalize(&storage).ok().as_deref() != Some(storage.as_path())
                {
                    return Err(Verify);
                }
            }
            // The Runtime has not created its storage yet: nothing to
            // verify, and the path is still denied so it is protected from
            // the moment it appears.
            Err(error) if error == Errno::NOENT => (),
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }
}

/// Every ancestor from the filesystem root down to `directory` must be an
/// ordinary directory, and `directory` must be spelled the way the OS
/// resolves it. With `allow_missing`, an `ENOENT` at any level yields
/// `None`: the registry has not been created yet. Every other failure, and
/// an ancestor that is not an ordinary directory, makes the directory
/// untrusted.
fn physical_directory(directory: &Path, allow_missing: bool) -> Result<Option<Stat>, Verify> {
    let mut ancestors = Vec::new();
    for parent in Some(directory)
        .into_iter()
        .chain(directory.ancestors().skip(1))
    {
        ancestors.push(parent);
    }
    ancestors.reverse();
    let mut expected: Option<Stat> = None;
    for parent in ancestors {
        let stat = match statat(CWD, parent, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(error) if allow_missing && error == Errno::NOENT => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if !is_directory(&stat) {
            return Err(Verify);
        }
        expected = Some(stat);
    }
    let expected = expected.ok_or(Verify)?;
    if std::fs::canonicalize(directory).ok().as_deref() != Some(directory)
        || !same_entry(
            &expected,
            &statat(CWD, directory, AtFlags::SYMLINK_NOFOLLOW)?,
        )
    {
        return Err(Verify);
    }
    Ok(Some(expected))
}

/// The registry directory: an ordinary directory tree that resolves to its
/// own spelling, owned by this account and writable by no one else.
fn trusted_directory(
    directory: &Path,
    uid: u32,
    allow_missing: bool,
) -> Result<Option<Stat>, Verify> {
    let Some(stat) = physical_directory(directory, allow_missing)? else {
        return Ok(None);
    };
    if stat.st_uid != uid || stat.st_mode & 0o022 != 0 {
        return Err(Verify);
    }
    Ok(Some(stat))
}

/// One unit name: `anywhere-device-<64 lower-case hex>.service`, exactly.
fn managed_service(name: &OsStr) -> bool {
    static PATTERN: OnceLock<Regex> = OnceLock::new();
    let Some(text) = name.to_str() else {
        return false;
    };
    PATTERN
        .get_or_init(|| Regex::new(r"^anywhere-device-[a-f0-9]{64}\.service$").expect("fixed pattern"))
        .is_match(text)
}

/// An entry's own name, skipping the two the OS lists for every directory.
fn entry_name(entry: &rustix::fs::DirEntry) -> Option<&OsStr> {
    let bytes = entry.file_name().to_bytes();
    (!matches!(bytes, b"." | b"..")).then(|| OsStr::from_bytes(bytes))
}

fn is_regular(stat: &Stat) -> bool {
    FileType::from_raw_mode(stat.st_mode).is_file()
}

fn is_directory(stat: &Stat) -> bool {
    FileType::from_raw_mode(stat.st_mode).is_dir()
}

/// dev/ino equality: the same inode.
fn same_entry(left: &Stat, right: &Stat) -> bool {
    (left.st_dev, left.st_ino) == (right.st_dev, right.st_ino)
}

/// dev/ino/ctime/mtime equality: the same inode, unchanged since read.
fn same_version(left: &Stat, right: &Stat) -> bool {
    same_entry(left, right)
        && (left.st_ctime, left.st_ctime_nsec) == (right.st_ctime, right.st_ctime_nsec)
        && (left.st_mtime, left.st_mtime_nsec) == (right.st_mtime, right.st_mtime_nsec)
}

/// An absolute path spelt exactly as the OS would resolve it: no `.`,
/// `..`, empty component or trailing slash, not the filesystem root, and
/// holding neither a NUL nor a backslash.
fn canonical_spelling(path: &Path) -> bool {
    let bytes = path.as_os_str().as_encoded_bytes();
    if !path.is_absolute()
        || bytes.contains(&0)
        || bytes.contains(&b'\\')
        || path.parent().is_none()
    {
        return false;
    }
    // `Path` compares by components, which drops a trailing separator and
    // collapses `a//b`; the *spelling* is what must be canonical, so the
    // components are joined with one separator each and compared byte for
    // byte. This refuses `a/`, `a//b` and `a/./b` alike, exactly as the
    // host's own `resolve(v) === value` does.
    let mut joined: Vec<u8> = Vec::with_capacity(bytes.len());
    for part in path.components() {
        match part {
            Component::RootDir => joined.push(b'/'),
            Component::Normal(name) => {
                if joined.last() != Some(&b'/') {
                    joined.push(b'/');
                }
                joined.extend_from_slice(name.as_encoded_bytes());
            }
            // A `.` or `..` is never a canonical component.
            Component::CurDir | Component::ParentDir | Component::Prefix(_) => return false,
        }
    }
    bytes == joined.as_slice()
}

/// The data root one unit declares, or `None` for a legacy unit without a
/// declaration. The declaration is one line beginning with the marker;
/// anything else that mentions the data root, a second declaration, a NUL,
/// text that is not UTF-8, or a value that is not canonical base64 for a
/// canonical path all refuse the unit.
fn declared_root(bytes: &[u8]) -> Result<Option<PathBuf>, Verify> {
    let text = std::str::from_utf8(bytes).map_err(|_| Verify)?;
    if text.contains('\0') {
        return Err(Verify);
    }
    static MENTION: OnceLock<Regex> = OnceLock::new();
    static VALUE: OnceLock<Regex> = OnceLock::new();
    let mention = MENTION.get_or_init(|| {
        Regex::new(r"^\s*(?:AnywhereDataRoot\b|[#;].*AnywhereDataRoot\b)").expect("fixed pattern")
    });
    let value = VALUE.get_or_init(|| Regex::new(r"^[A-Za-z0-9+/]+={0,2}$").expect("fixed pattern"));
    let mut declared: Option<&str> = None;
    for line in text.split('\n') {
        if let Some(rest) = line.strip_prefix(MARKER) {
            if declared.is_some() {
                return Err(Verify);
            }
            declared = Some(rest);
        } else if mention.is_match(line) {
            return Err(Verify);
        }
    }
    // Old Anywhere units have no marker. Their account-level base is protected
    // by the embedder's scope.
    let Some(declared) = declared else {
        return Ok(None);
    };
    if !value.is_match(declared) {
        return Err(Verify);
    }
    let raw = BASE64.decode(declared).map_err(|_| Verify)?;
    // Padding beyond the canonical encoding is refused: it would make one
    // root spell two ways.
    if BASE64.encode(&raw) != declared {
        return Err(Verify);
    }
    let root = std::str::from_utf8(&raw).map_err(|_| Verify)?;
    if !canonical_spelling(Path::new(root)) || has_runtime_storage_component(Path::new(root)) {
        return Err(Verify);
    }
    Ok(Some(PathBuf::from(root)))
}

/// Directory containment, not a string prefix: `/a/bc` is not inside `/a/b`.
fn contains(root: &Path, candidate: &Path) -> bool {
    let root_depth = root.components().count();
    candidate.components().count() >= root_depth
        && candidate
            .components()
            .take(root_depth)
            .eq(root.components())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        io::Write,
        os::unix::fs::{OpenOptionsExt, PermissionsExt},
    };

    const SERVICE: &str =
        "anywhere-device-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.service";
    const OLD_SERVICE: &str =
        "anywhere-device-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.service";

    /// One throwaway tree per case, laid out as the host would: the
    /// registry beside the data root it names, every path the real one.
    struct Tree {
        _temp: tempfile::TempDir,
        root: PathBuf,
    }

    impl Tree {
        fn new() -> Self {
            let temp = tempfile::Builder::new()
                .prefix("device-storage-registry-")
                .tempdir()
                .unwrap();
            // The real path: the system temp dir is often reached through a
            // link, which `capture` rightly refuses as an ancestor.
            let root = fs::canonicalize(temp.path()).unwrap();
            for name in ["registry", "data", "elsewhere"] {
                fs::create_dir(root.join(name)).unwrap();
            }
            fs::set_permissions(root.join("registry"), fs::Permissions::from_mode(0o700)).unwrap();
            Self { _temp: temp, root }
        }

        fn path(&self, name: &str) -> PathBuf {
            self.root.join(name)
        }

        fn registry(&self) -> PathBuf {
            self.path("registry")
        }

        fn unit(&self) -> PathBuf {
            self.registry().join(SERVICE)
        }

        fn storage(&self, data: &str) -> PathBuf {
            self.path(data).join(STORAGE_NAME)
        }

        /// Write one owner-private unit declaring `data`.
        fn declare(&self, data: &str) {
            write_private(&self.unit(), &marker(self.path(data)));
        }

        fn captured(&self) -> StorageRegistry {
            StorageRegistry::capture(&self.registry()).unwrap()
        }
    }

    fn marker(root: impl AsRef<Path>) -> Vec<u8> {
        format!(
            "# AnywhereDataRoot={}\n",
            BASE64.encode(root.as_ref().as_os_str().as_encoded_bytes())
        )
        .into_bytes()
    }

    fn write_private(path: &Path, bytes: &[u8]) {
        let mut options = fs::OpenOptions::new();
        options.write(true).create(true).truncate(true).mode(0o600);
        options.open(path).unwrap().write_all(bytes).unwrap();
    }

    fn chmod(path: impl AsRef<Path>, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    /// What a caller can rely on: the roots, or the refusal's code. Every
    /// refusal is a `Fault::rejected`, known not to have executed anything,
    /// and its detail never names a path.
    fn verdict(result: Result<Vec<PathBuf>, Fault>) -> Result<Vec<PathBuf>, &'static str> {
        result.map_err(|fault| {
            let (code, detail) = fault.code_and_detail();
            assert_eq!(code, "PERMISSION_DENIED");
            assert_eq!(detail, super::DENIED);
            code
        })
    }

    const DENIED: Result<Vec<PathBuf>, &'static str> = Err("PERMISSION_DENIED");

    /// A registered data root yields its storage directory; the registry
    /// itself joins only when asked for. A later registration is seen by the
    /// next read without a new capture.
    // @proves DV-28
    #[test]
    fn a_registered_data_root_yields_its_storage_directory() {
        let tree = Tree::new();
        let mut reader = tree.captured();
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![]),
            "an empty registry protects nothing but itself"
        );
        assert_eq!(
            verdict(reader.denied_roots(true)),
            Ok(vec![tree.registry()]),
            "the existing registry is protected before any unit names a root"
        );
        tree.declare("data");
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![tree.storage("data")])
        );
        assert_eq!(
            verdict(reader.denied_roots(true)),
            Ok(vec![tree.registry(), tree.storage("data")])
        );
    }

    /// Several units, one data root: answered once, sorted.
    // @proves DV-28
    #[test]
    fn roots_are_deduplicated_and_sorted() {
        let tree = Tree::new();
        // Two units, one data root: answered once. Then a second root.
        write_private(&tree.registry().join(SERVICE), &marker(tree.path("data")));
        write_private(
            &tree.registry().join(OLD_SERVICE),
            &marker(tree.path("data")),
        );
        let mut reader = tree.captured();
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![tree.storage("data")])
        );
        write_private(
            &tree.registry().join("anywhere-device-cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc.service"),
            &marker(tree.path("elsewhere")),
        );
        let mut expected = vec![tree.storage("data"), tree.storage("elsewhere")];
        expected.sort();
        assert_eq!(verdict(reader.denied_roots(false)), Ok(expected));
    }

    /// A registry that does not exist yet is accepted with its existing
    /// ancestors checked; while it stays absent the answer is empty — even
    /// with the registry asked for. Once the host creates it, it is
    /// verified in full and read.
    // @proves DV-28
    #[test]
    fn a_registry_that_does_not_exist_yet_is_read_once_it_appears() {
        let tree = Tree::new();
        let absent = tree.path("new/deeper/registry");
        let mut reader = StorageRegistry::capture(&absent).unwrap();
        assert_eq!(verdict(reader.denied_roots(true)), Ok(vec![]));
        assert_eq!(verdict(reader.denied_roots(false)), Ok(vec![]));
        fs::create_dir_all(&absent).unwrap();
        chmod(&absent, 0o700);
        assert_eq!(verdict(reader.denied_roots(true)), Ok(vec![absent.clone()]));
        write_private(&absent.join(SERVICE), &marker(tree.path("data")));
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![tree.storage("data")])
        );
        // Pinned by now: removing it is a replacement, not "not there yet".
        fs::remove_dir_all(&absent).unwrap();
        assert_eq!(verdict(reader.denied_roots(false)), DENIED);
    }

    /// A registry created after capture but unsafe — writable by others —
    /// is refused the moment it appears, not trusted because it was once
    /// absent.
    // @proves DV-28
    #[test]
    fn an_unsafe_registry_created_later_is_refused() {
        let tree = Tree::new();
        let absent = tree.path("late");
        let mut reader = StorageRegistry::capture(&absent).unwrap();
        fs::create_dir(&absent).unwrap();
        chmod(&absent, 0o777);
        assert_eq!(verdict(reader.denied_roots(false)), DENIED);
    }

    /// Unrelated entries and legacy units without a declaration are
    /// ignored; a dangling link under another name is not a unit.
    // @proves DV-28
    #[test]
    fn unrelated_and_legacy_units_are_ignored() {
        let tree = Tree::new();
        write_private(
            &tree.registry().join(OLD_SERVICE),
            b"[Service]\nExecStart=/bin/true\n",
        );
        std::os::unix::fs::symlink(
            "/not/a/registry-record",
            tree.registry().join("other.service"),
        )
        .unwrap();
        write_private(&tree.registry().join("notes.txt"), b"anything");
        let mut reader = tree.captured();
        assert_eq!(verdict(reader.denied_roots(false)), Ok(vec![]));
    }

    /// Every malformed declaration refuses the whole read: a doubled marker,
    /// text that is not base64, a non-canonical path, a path through a link,
    /// padding beyond the canonical encoding, an over-sized unit, a NUL,
    /// and any other line that mentions the data root.
    // @proves DV-28
    #[test]
    fn malformed_units_refuse_the_read() {
        let tree = Tree::new();
        let transit = tree.path("transit");
        std::os::unix::fs::symlink(&tree.root, &transit).unwrap();
        let unit = tree.unit();
        let mut reader = tree.captured();
        let good = marker(tree.path("data"));
        let padding = [good.trim_ascii_end(), b"=\n"].concat();
        let oversized = vec![b'A'; MAX_SERVICE_BYTES as usize + 1];
        let mut with_nul = good.clone();
        with_nul.push(0);
        let mut foreign_mention = good.clone();
        foreign_mention.extend_from_slice(b"# AnywhereDataRoot is checked elsewhere\n");
        for (label, bytes) in [
            ("doubled marker", [good.clone(), good.clone()].concat()),
            ("not base64", b"# AnywhereDataRoot=not!base64\n".to_vec()),
            ("trailing slash", marker(tree.path("data").join(""))),
            ("through a link", marker(transit.join("data"))),
            ("extra padding", padding),
            ("over-sized unit", oversized),
            ("NUL", with_nul),
            ("foreign mention", foreign_mention),
        ] {
            write_private(&unit, &bytes);
            assert_eq!(verdict(reader.denied_roots(false)), DENIED, "{label}");
        }
    }

    /// A unit that is not an owner-private ordinary file with one link is
    /// refused: group-readable, hard-linked elsewhere, replaced by a link,
    /// or a named pipe.
    // @proves DV-28
    #[test]
    fn units_that_are_not_owner_private_single_link_files_are_refused() {
        let tree = Tree::new();
        tree.declare("data");
        let unit = tree.unit();
        let mut reader = tree.captured();
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![tree.storage("data")]),
            "the fixture starts trusted"
        );
        chmod(&unit, 0o620);
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "group-readable"
        );
        chmod(&unit, 0o600);
        fs::hard_link(&unit, tree.registry().join("external-link")).unwrap();
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "a second hard link"
        );
        fs::remove_file(&unit).unwrap();
        std::os::unix::fs::symlink(tree.registry().join("external-link"), &unit).unwrap();
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "a link in the unit's place"
        );
        fs::remove_file(&unit).unwrap();
        // `rustix::fs::mknodat` is not built on macOS; the same tool the
        // Node baseline uses makes the pipe on every host.
        let status = std::process::Command::new("mkfifo")
            .arg(&unit)
            .status()
            .unwrap();
        assert!(status.success(), "mkfifo must succeed on the test host");
        assert_eq!(verdict(reader.denied_roots(false)), DENIED, "a named pipe");
    }

    /// The fixed bounds: at most 1024 entries in all, at most 256 units.
    /// One past either bound refuses the read.
    // @proves DV-28
    #[test]
    fn the_entry_and_unit_bounds_are_fixed() {
        let tree = Tree::new();
        let mut reader = tree.captured();
        for index in 0..MAX_SERVICES {
            let name = format!("anywhere-device-{index:0>64x}.service");
            write_private(&tree.registry().join(name), &marker(tree.path("data")));
        }
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![tree.storage("data")]),
            "exactly the unit bound"
        );
        write_private(
            &tree
                .registry()
                .join(format!("anywhere-device-{:0>64x}.service", MAX_SERVICES)),
            &marker(tree.path("data")),
        );
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "one unit past the bound"
        );

        let tree = Tree::new();
        let mut reader = tree.captured();
        let others = MAX_ENTRIES - MAX_SERVICES;
        for index in 0..others {
            write_private(
                &tree.registry().join(format!("notes-{index:0>5}.txt")),
                b"x",
            );
        }
        for index in 0..MAX_SERVICES {
            write_private(
                &tree
                    .registry()
                    .join(format!("anywhere-device-{index:0>64x}.service")),
                &marker(tree.path("data")),
            );
        }
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![tree.storage("data")]),
            "exactly the entry bound"
        );
        write_private(&tree.registry().join("one-more.txt"), b"x");
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "one entry past the bound"
        );
    }

    /// The registry directory must be this account's own and writable by no
    /// one else, at capture and at every later read.
    // @proves DV-28
    #[test]
    fn a_registry_writable_by_others_is_refused() {
        let tree = Tree::new();
        chmod(tree.registry(), 0o770);
        assert!(matches!(
            StorageRegistry::capture(&tree.registry()),
            Err(StartupError::RunProfile)
        ));
        chmod(tree.registry(), 0o700);
        let mut reader = tree.captured();
        chmod(tree.registry(), 0o777);
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "made unsafe after capture"
        );
    }

    /// A registry reached through a link, or one whose ancestor is a link,
    /// is not a registry this reader trusts: the spelling is not the real
    /// path.
    // @proves DV-28
    #[test]
    fn a_registry_through_a_link_is_refused() {
        let tree = Tree::new();
        let transit = tree.path("transit");
        std::os::unix::fs::symlink(&tree.root, &transit).unwrap();
        assert!(matches!(
            StorageRegistry::capture(&transit.join("registry")),
            Err(StartupError::RunProfile)
        ));
        // A genuinely absent path is valid, but a missing suffix after a
        // dangling link must still fail.
        let dangling = tree.path("dangling");
        std::os::unix::fs::symlink(tree.path("missing"), &dangling).unwrap();
        assert!(matches!(
            StorageRegistry::capture(&dangling.join("registry")),
            Err(StartupError::RunProfile)
        ));
    }

    /// The registry is replaced after capture — renamed away and recreated
    /// at the same name — the pinned identity no longer matches and the
    /// read is refused rather than trusting the replacement.
    // @proves DV-28
    #[test]
    fn a_replaced_registry_is_refused() {
        let tree = Tree::new();
        let mut reader = tree.captured();
        tree.declare("data");
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![tree.storage("data")])
        );
        fs::rename(tree.registry(), tree.path("registry-old")).unwrap();
        assert_eq!(verdict(reader.denied_roots(false)), DENIED, "removed");
        fs::create_dir(tree.registry()).unwrap();
        chmod(tree.registry(), 0o700);
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "a new directory at the same name"
        );
        // A fresh capture trusts the replacement on its own terms.
        assert_eq!(verdict(tree.captured().denied_roots(false)), Ok(vec![]));
    }

    /// A data root that contains or lies inside the registry or a system
    /// tree is refused in both directions.
    // @proves DV-28
    #[test]
    fn a_data_root_overlapping_the_registry_or_a_system_tree_is_refused() {
        let tree = Tree::new();
        let mut reader = tree.captured();
        let unit = tree.unit();
        // The registry itself.
        write_private(&unit, &marker(tree.registry()));
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "the registry itself"
        );
        // An ancestor of the registry contains it.
        write_private(&unit, &marker(&tree.root));
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "an ancestor of the registry"
        );
        // A system tree, and something inside one.
        write_private(&unit, &marker("/proc"));
        assert_eq!(verdict(reader.denied_roots(false)), DENIED, "a system tree");
        write_private(&unit, &marker("/dev"));
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "another system tree"
        );
        // The filesystem root contains everything.
        write_private(&unit, &marker("/"));
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "the filesystem root"
        );
    }

    /// The data root's ancestors need only be ordinary directories; but a
    /// root that does not exist, or one reached through a link, is refused.
    /// Its storage directory, when present, must be this account's own and
    /// writable by no one else, and not a link.
    // @proves DV-28
    #[test]
    fn the_data_root_and_its_storage_are_verified() {
        let tree = Tree::new();
        // A shared ancestor is the server's business, not the root's.
        fs::create_dir(tree.path("shared")).unwrap();
        fs::create_dir(tree.path("shared/data")).unwrap();
        chmod(tree.path("shared"), 0o777);
        let mut reader = tree.captured();
        write_private(&tree.unit(), &marker(tree.path("shared/data")));
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![tree.storage("shared/data")]),
            "a shared ancestor is admitted"
        );

        write_private(&tree.unit(), &marker(tree.path("missing-root")));
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "a data root that does not exist"
        );

        let transit = tree.path("transit");
        std::os::unix::fs::symlink(&tree.root, &transit).unwrap();
        write_private(&tree.unit(), &marker(transit.join("data")));
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "a data root through a link"
        );

        write_private(&tree.unit(), &marker(tree.path("data")));
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![tree.storage("data")]),
            "no storage yet: still denied, nothing to verify"
        );
        fs::create_dir(tree.storage("data")).unwrap();
        chmod(tree.storage("data"), 0o700);
        assert_eq!(
            verdict(reader.denied_roots(false)),
            Ok(vec![tree.storage("data")]),
            "an owner-private storage directory"
        );
        chmod(tree.storage("data"), 0o770);
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "a group-writable storage directory"
        );
        chmod(tree.storage("data"), 0o700);
        fs::remove_dir(tree.storage("data")).unwrap();
        std::os::unix::fs::symlink(tree.path("elsewhere"), tree.storage("data")).unwrap();
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "a link in the storage's place"
        );
    }

    /// A data root spelt with the storage name in it is refused, and the
    /// registry may not be declared inside one either.
    // @proves DV-28
    #[test]
    fn a_root_through_a_storage_directory_is_refused() {
        let tree = Tree::new();
        fs::create_dir_all(tree.path("data").join(STORAGE_NAME).join("inner")).unwrap();
        let mut reader = tree.captured();
        write_private(
            &tree.unit(),
            &marker(tree.path("data").join(STORAGE_NAME).join("inner")),
        );
        assert_eq!(
            verdict(reader.denied_roots(false)),
            DENIED,
            "a data root inside a storage directory"
        );
        assert!(matches!(
            StorageRegistry::capture(&tree.path("data").join(STORAGE_NAME).join("registry")),
            Err(StartupError::RunProfile)
        ));
    }

    /// Capture admits only an absolute canonical spelling: a relative path,
    /// the filesystem root, a trailing `..`, a backslash, or a NUL refuse
    /// the start.
    // @proves DV-28
    #[test]
    fn capture_requires_a_canonical_spelling() {
        let tree = Tree::new();
        let with_nul = PathBuf::from(format!("{}/registry\0", tree.root.display()));
        for directory in [
            PathBuf::from("relative/registry"),
            PathBuf::from("/"),
            PathBuf::from("/tmp/.."),
            PathBuf::from("/tmp/x\\y"),
            with_nul,
        ] {
            assert!(
                matches!(
                    StorageRegistry::capture(&directory),
                    Err(StartupError::RunProfile)
                ),
                "refused"
            );
        }
        assert!(
            StorageRegistry::capture(&tree.registry()).is_ok(),
            "the real path is accepted"
        );
    }

    /// The storage name is recognised as a path component on its own, in
    /// either letter case on macOS, and not as a longer name's fragment.
    // @proves DV-28
    #[test]
    fn the_storage_name_is_matched_as_a_whole_component() {
        assert!(has_runtime_storage_component(Path::new(
            "/a/.anywhere-device-runtime/b"
        )));
        assert!(has_runtime_storage_component(Path::new(
            "/.anywhere-device-runtime"
        )));
        assert!(!has_runtime_storage_component(Path::new(
            "/a/.anywhere-device-runtime-x/b"
        )));
        assert!(!has_runtime_storage_component(Path::new(
            "/a/x.anywhere-device-runtime"
        )));
        if cfg!(target_os = "macos") {
            assert!(has_runtime_storage_component(Path::new(
                "/a/.Anywhere-Device-Runtime"
            )));
        }
    }
}
