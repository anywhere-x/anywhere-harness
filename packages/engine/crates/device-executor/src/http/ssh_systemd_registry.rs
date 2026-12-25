//! Where the running systemd user manager keeps this account's units, for
//! the SSH dual-transport listener.
//!
//! The ordinary SSH product reserves its package tree and the Runtime
//! storage trees (`ssh_storage_registry`). Which directory holds the units
//! that name those trees is *the manager's* decision, not this account's
//! environment: SSH's `XDG_CONFIG_HOME` and `systemd-analyze`'s own defaults
//! can both differ from the `Manager.UnitPath` of the manager that will
//! actually load the unit. So this module asks that one manager, read-only,
//! and trusts only what it can verify.
//!
//! The order of trust is fixed, and each step yields only a directory this
//! account could verify:
//!
//! 1. one directory already holding a managed unit — the registration wins;
//! 2. failing that, the first persistent directory in the manager's lookup
//!    order a later installation would also choose;
//! 3. failing that, the physical default under the account's home;
//! 4. failing that, any persistent lookup directory of this account (read
//!    only — the reserved-name checks stay active);
//! 5. failing that, a checked, absent path under the package tree.
//!
//! Every step can refuse. A registration split over two directories, a
//! masked or foreign unit, a shared directory another account could write,
//! a path under `/proc` the manager would resolve in its own context, a
//! bus that will not answer, a reply too large to be a unit path list: each
//! is "cannot prove it", and the start is refused rather than guessed.
//!
//! Nothing here is created, written or activated. Ask the bus whether the
//! manager is running, then read `UnitPath` from its unique connection name.
//! When the manager has no owner, use the default directory under the
//! account's home.

use std::{
    ffi::{OsStr, OsString},
    io::{ErrorKind, Read},
    os::unix::ffi::{OsStrExt, OsStringExt},
    path::{Component, Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::OnceLock,
    thread,
    time::{Duration, Instant},
};

use regex::Regex;
use rustix::{
    fs::{
        self, AtFlags, CWD, Dir, FileType, Mode, OFlags, Stat, accessat, openat, readlinkat,
        statat, statfs,
    },
    io::Errno,
};
use serde::Deserialize;

use super::StartupError;

/// Upper bound of `busctl`'s `UnitPath` reply. A longer reply is not a unit
/// path list; it is not read.
const MAX_REPLY_BYTES: u64 = 64 * 1024;
/// Upper bound of the two short replies: one passwd line, one boolean.
const MAX_LINE_BYTES: u64 = 8 * 1024;
/// Lookup directories the manager may name.
const MAX_LOOKUPS: usize = 64;
/// Entries read across every lookup directory before the listing is not
/// something this reader enumerates.
const MAX_ENTRIES: usize = 65_536;
/// Links one walk follows before the path is not trusted.
const MAX_LINKS: usize = 40;
/// One path, in bytes, at which it is no longer a path this reader spells.
const MAX_PATH_BYTES: usize = 4096;
/// One component, in bytes.
const MAX_NAME_BYTES: usize = 255;
/// The two tools may run this long before they are stopped and the answer
/// refused: `getent` and `NameHasOwner` two seconds, `UnitPath` eight.
const SHORT_TOOL_LIMIT: Duration = Duration::from_secs(2);
const LONG_TOOL_LIMIT: Duration = Duration::from_secs(8);
/// The fixed environment of both tools. Nothing of this process's own
/// environment reaches them.
const TOOL_ENV: &[(&str, &str)] = &[("PATH", "/usr/sbin:/usr/bin:/sbin:/bin"), ("LC_ALL", "C")];
/// Where a tool may be, in the order `TOOL_ENV`'s `PATH` names them.
const TOOL_PATH: &[&str] = &["/usr/sbin", "/usr/bin", "/sbin", "/bin"];
const GETENT: &str = "getent";
const BUSCTL: &str = "busctl";
/// The first question: whether the name has an owner. `NameHasOwner` is a
/// method of the bus daemon (`org.freedesktop.DBus`), never forwarded to the
/// named service, so asking it cannot start anything — this is the guard
/// that keeps the second question from activating a manager.
const NAME_OWNER_ARGUMENTS: &[&str] = &[
    "--user",
    "--no-pager",
    "call",
    "org.freedesktop.DBus",
    "/org/freedesktop/DBus",
    "org.freedesktop.DBus",
    "NameHasOwner",
    "s",
    "org.freedesktop.systemd1",
];
/// Resolve the running manager's unique connection name through the bus.
/// Reading a property from that unique name cannot activate a replacement
/// if the original manager exits between the two calls.
const GET_OWNER_ARGUMENTS: &[&str] = &[
    "--user",
    "--no-pager",
    "call",
    "org.freedesktop.DBus",
    "/org/freedesktop/DBus",
    "org.freedesktop.DBus",
    "GetNameOwner",
    "s",
    "org.freedesktop.systemd1",
];

fn unique_bus_name(reply: &[u8]) -> Option<&str> {
    let text = std::str::from_utf8(reply.trim_ascii()).ok()?;
    let name = text.strip_prefix("s \"")?.strip_suffix('"')?;
    let components = name.strip_prefix(':')?;
    if name.len() > 255 || !components.contains('.') {
        return None;
    }
    components.split('.').all(valid_bus_component).then_some(name)
}

fn valid_bus_component(component: &str) -> bool {
    !component.is_empty() && component.bytes().all(|byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')
    })
}

/// Trees a unit directory may not lie in: their contents do not survive a
/// reboot or are not a real filesystem.
const VOLATILE_ROOTS: &[&str] = &[
    "/run",
    "/var/run",
    "/var/lock",
    "/proc",
    "/sys",
    "/dev",
    "/tmp",
    "/var/tmp",
];
/// Linux `statfs` magics of filesystems whose contents do not survive a
/// reboot, the baseline's list: tmpfs, ramfs, hugetlbfs, procfs and two
/// older magic numbers it keeps. Network filesystems stay eligible.
const VOLATILE_FILESYSTEMS: [u64; 6] = [
    0x0102_1994, // tmpfs
    0x8584_58f6, // ramfs
    0x9584_58f6, // hugetlbfs
    0x9fa0,      // procfs
    0x6265_6572,
    0x1cd1,
];
/// The Runtime storage directory. A registry under it would be a registry
/// inside the tree it protects.
const STORAGE_NAME: &str = ".anywhere-device-runtime";
/// The last resort: a checked, absent path under the package tree.
const EMPTY_REGISTRY: &str = ".empty-systemd-registry";
const FIXED: &str = "fixed pattern";

/// The one refusal. Nothing about *why* leaves this module: the caller
/// learns the registry could not be placed, never what was found where.
#[derive(Debug)]
struct Refused;

impl From<std::io::Error> for Refused {
    fn from(_: std::io::Error) -> Self {
        Self
    }
}

impl From<Errno> for Refused {
    fn from(_: Errno) -> Self {
        Self
    }
}

/// What one path resolved to: every component walked, every link followed.
#[derive(Debug)]
struct Resolved {
    /// The physical path: links and `..` resolved.
    directory: PathBuf,
    /// The final node, `None` when some component is missing.
    info: Option<Node>,
    /// The last existing directory on the way: the one a missing suffix
    /// would be created under.
    ancestor: (PathBuf, Node),
    /// Whether any part of the walked chain lies in a volatile tree.
    volatile: bool,
}

/// One node on a walked chain, as the filesystem has it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Node {
    uid: u32,
    mode: u32,
    kind: Kind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Directory,
    File,
    Link,
    Socket,
    Other,
}

impl Node {
    /// Writable by group or others.
    fn shared(&self) -> bool {
        self.mode & 0o022 != 0
    }

    /// Owned by this account or by root.
    fn trusted(&self, uid: u32) -> bool {
        self.uid == uid || self.uid == 0
    }
}

/// Everything this module asks of the outside world. The selection is
/// written once against this; the host answers with the real filesystem
/// and bus, the tests with a table of nodes.
trait Host {
    /// The account: its real and effective UID. `None` where there is no
    /// user manager to ask at all.
    fn uid(&self) -> Option<(u32, u32)>;
    /// The home the login database names for `uid`.
    fn login_home(&self, uid: u32) -> Option<PathBuf>;
    /// `realpath`: every link and `..` resolved.
    fn realpath(&self, path: &Path) -> std::io::Result<PathBuf>;
    /// `lstat`: the node itself, never through a link. `None` when absent.
    fn lstat(&self, path: &Path) -> std::io::Result<Option<Node>>;
    /// The text a link holds.
    fn readlink(&self, path: &Path) -> std::io::Result<Vec<u8>>;
    /// Whether the account may access `path` with `access`.
    fn access(&self, path: &Path, access: Access) -> std::io::Result<()>;
    /// The filesystem type at `path`, as a Linux `statfs` magic.
    fn filesystem(&self, path: &Path) -> std::io::Result<u64>;
    /// The names a directory holds, without `.` and `..`.
    fn entries(&self, path: &Path) -> std::io::Result<Vec<Vec<u8>>>;
    /// How the account's bus answered whether `org.freedesktop.systemd1`
    /// has an owner. `None`: the question could not be answered.
    fn name_owner(&self, uid: u32) -> Option<Answer>;
    /// `Manager.UnitPath`, verbatim: the manager's own lookup order. `None`
    /// when the manager did not answer or the reply was not a unit path
    /// list.
    fn unit_path(&self, uid: u32) -> Option<Vec<String>>;
}

/// How the bus answered the one question asked before the manager is asked
/// anything else.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    Owned,
    Unowned,
    /// The tool that would ask is not installed on this host.
    ToolMissing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Access {
    Execute,
    Read,
    /// `W_OK | X_OK`, the one way the installer judges a directory: it
    /// must be able to create a unit in it and to search it.
    WriteExecute,
}

/// One lookup directory after inspection.
struct Entry {
    /// What the manager said, before any link was followed.
    logical: PathBuf,
    resolved: Resolved,
}

/// What the manager's lookup directories hold, read once.
struct Snapshot {
    entries: Vec<Entry>,
    /// The one directory holding a managed unit or a reservation, when
    /// there is exactly one.
    registered: Option<PathBuf>,
    has_managed_units: bool,
}

/// Where the running user manager keeps this account's units.
///
/// `account_home` is the physical home directory of the account the Device
/// runs as; `package_root` the account's package tree (`<home>/.local/share/
/// anywhere-device-runtime`), under which the last-resort absent path lies.
/// The answer is an absolute, canonical, physical path that either exists
/// and is this account's own, writable by no one else, or does not exist
/// and would be created under a directory that is. Nothing is created.
///
/// When no user manager can be reached the answer is the default under the
/// home, `<account_home>/.config/systemd/user`, as it has always been: a
/// host without a manager has no other registry to protect. Every other
/// failure refuses.
pub(super) fn discover(account_home: &Path, package_root: &Path) -> Result<PathBuf, StartupError> {
    discover_with(&System, account_home, package_root).map_err(|_| StartupError::RunProfile)
}

/// The selection, written against whatever can answer for the host.
fn discover_with(
    host: &impl Host,
    account_home: &Path,
    package_root: &Path,
) -> Result<PathBuf, Refused> {
    let fallback = account_home.join(".config/systemd/user");
    if !canonical(account_home) || !canonical(package_root) {
        return Err(Refused);
    }
    // A root account has no user manager of its own and no business running
    // the Device this way; a set-UID process is not the account it appears
    // to be. Neither may ask the bus.
    let Some((uid, euid)) = host.uid() else {
        return Ok(fallback);
    };
    if uid == 0 || euid != uid {
        return Ok(fallback);
    }
    // The login database, not the session's `HOME`, decides which manager
    // this account owns. A fixture home or an overridden environment must
    // never reach the login account's manager.
    let Some(login_home) = host.login_home(uid) else {
        return Ok(fallback);
    };
    let runtime_dir = runtime_dir_of(uid);
    // The login home must be this home, and the account's own runtime
    // directory and bus socket must be there, owned by the account and not
    // through a link. Anything else is "no manager to ask".
    let reachable = (|| -> Result<bool, Refused> {
        if host.realpath(&login_home)? != account_home {
            return Ok(false);
        }
        let runtime = inspect(host, &runtime_dir, uid, true)?;
        if runtime.directory != runtime_dir || runtime.info.is_none_or(|node| node.uid != uid) {
            return Ok(false);
        }
        let socket = host.lstat(&runtime_dir.join("bus"))?;
        Ok(socket.is_some_and(|node| node.kind == Kind::Socket && node.uid == uid))
    })();
    if !reachable.unwrap_or(false) {
        return Ok(fallback);
    }
    // A session bus can exist on its own. Whether the systemd name has an
    // owner is asked without activating anything on that bus.
    match host.name_owner(uid) {
        Some(Answer::Owned) => (),
        Some(Answer::Unowned) => return Ok(fallback),
        // No tool at all: only a manager that is not running makes that a
        // fallback; a private socket says one is.
        Some(Answer::ToolMissing) => match host.lstat(&runtime_dir.join("systemd/private")) {
            Ok(None) => return Ok(fallback),
            _ => return Err(Refused),
        },
        None => return Err(Refused),
    }
    let snapshot = snapshot(host, uid)?;
    // 1. An existing registration wins, and it must be the only one.
    if snapshot.has_managed_units {
        let Some(registered) = snapshot.registered.as_deref() else {
            return Err(Refused);
        };
        for entry in snapshot.entries.iter().filter(|entry| {
            entry.resolved.directory == registered
                && entry.resolved.info.is_some()
                && is_unit_location(&entry.logical)
        }) {
            if owned_and_persistent(host, entry, uid)? {
                return if sdk_path(registered) {
                    Ok(registered.to_owned())
                } else {
                    Err(Refused)
                };
            }
        }
        return Err(Refused);
    }
    // 2. Follow the installer's choice, so a bridge opened later sees the
    //    registration the installer makes. `None` is "no usable registry",
    //    which the next steps handle; any other failure refuses.
    if let Some(directory) = select(host, &snapshot, uid, account_home)?
        && sdk_path(&directory)
    {
        return Ok(directory);
    }
    // 3. The default under the home, by its physical path. It is unrelated
    //    to the verified lookup list, so a default that cannot be inspected
    //    is skipped, not refused.
    if let Ok(physical) = inspect(host, &fallback, uid, true)
        && sdk_path(&physical.directory)
        && physical.info.is_none_or(|node| node.uid == uid)
    {
        return Ok(physical.directory);
    }
    // 4. Any persistent lookup directory of this account, read only.
    for entry in snapshot.entries.iter().filter(|entry| {
        entry.resolved.info.is_some()
            && is_unit_location(&entry.logical)
            && sdk_path(&entry.resolved.directory)
    }) {
        if owned_and_persistent(host, entry, uid)? {
            return Ok(entry.resolved.directory.clone());
        }
    }
    // 5. A checked, absent path under the denied package tree keeps the
    //    reserved-name checks active when there is no registry to follow.
    let empty = package_root.join(EMPTY_REGISTRY);
    let checked = inspect(host, &empty, uid, true)?;
    if checked.directory != empty
        || checked.info.is_some()
        || checked.ancestor.0 != package_root
        || checked.ancestor.1.uid != uid
        || !sdk_path(&empty)
    {
        return Err(Refused);
    }
    Ok(empty)
}

/// Whether `path` is spelt the way the OS resolves it: absolute, no `.`,
/// `..`, empty component, NUL or backslash, not the root.
fn canonical(path: &Path) -> bool {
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
    // byte.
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
            Component::CurDir | Component::ParentDir | Component::Prefix(_) => return false,
        }
    }
    bytes == joined.as_slice()
}

/// Whether a directory may hold this account's registry: not the root, and
/// no component is the Runtime storage directory.
fn sdk_path(directory: &Path) -> bool {
    directory.parent().is_some()
        && !directory.as_os_str().as_encoded_bytes().contains(&b'\\')
        && !directory.components().any(|part| {
            matches!(part, Component::Normal(name) if name.as_encoded_bytes() == STORAGE_NAME.as_bytes())
        })
}

/// Directory containment, not a string prefix: `/a/bc` is not inside `/a/b`.
fn contains(root: &str, candidate: &Path) -> bool {
    let root = Path::new(root);
    let depth = root.components().count();
    candidate.components().count() >= depth
        && candidate.components().take(depth).eq(root.components())
}

/// Whether any part of a walked chain lies in a tree whose contents do not
/// survive a reboot.
fn volatile_path(path: &Path, runtime_dir: &Path) -> bool {
    VOLATILE_ROOTS.iter().any(|root| contains(root, path)) || contains_path(runtime_dir, path)
}

fn contains_path(root: &Path, candidate: &Path) -> bool {
    let depth = root.components().count();
    candidate.components().count() >= depth
        && candidate.components().take(depth).eq(root.components())
}

/// A filesystem whose contents do not survive a reboot.
fn volatile_filesystem(kind: u64) -> bool {
    VOLATILE_FILESYSTEMS.contains(&kind)
}

fn runtime_dir_of(uid: u32) -> PathBuf {
    PathBuf::from(format!("/run/user/{uid}"))
}

/// A path's components in order, `..` kept so the walk can apply it the way
/// the manager would.
fn components(path: &Path) -> Vec<OsString> {
    path.components()
        .filter_map(|part| match part {
            Component::Normal(name) => Some(name.to_owned()),
            Component::ParentDir => Some(OsString::from("..")),
            Component::CurDir | Component::RootDir | Component::Prefix(_) => None,
        })
        .collect()
}

/// `base` joined with `parts` and normalised the way `path.join` does: `.``
/// and empty components dropped, `..` applied to the names before it.
fn joined(base: &Path, parts: &[OsString]) -> PathBuf {
    let mut names: Vec<&OsStr> = base
        .components()
        .filter_map(|part| match part {
            Component::Normal(name) => Some(name),
            _ => None,
        })
        .collect();
    for part in parts {
        if part.is_empty() || part == "." {
            continue;
        }
        if part == ".." {
            names.pop();
            continue;
        }
        names.push(part);
    }
    let mut path = PathBuf::from("/");
    for name in names {
        path.push(name);
    }
    path
}

/// A path this reader will spell: under the limit, not empty, no control
/// character, no NUL, no backslash, and valid UTF-8.
fn path_text(path: &Path) -> bool {
    !path.as_os_str().as_encoded_bytes().contains(&b'\\')
        && path.to_str().is_some_and(path_text_str)
}

/// The same rules, for text.
fn path_text_str(text: &str) -> bool {
    text.len() < MAX_PATH_BYTES
        && !text.is_empty()
        && !text
            .chars()
            .any(|character| character < ' ' || character == '\u{7f}' || character == '\u{FFFD}')
}

/// The text of a link: the same rules as a path.
fn link_text_ok(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok_and(path_text_str)
}

/// Walk `logical` from the root, component by component, following links
/// as the manager would resolve them — in its own context, so a path
/// through `/proc` is refused outright. The walk stops at the first missing
/// component when `allow_missing` is set, answering the physical path of
/// what is missing and the directory it would be under.
///
/// The account branch: every ancestor may be shared and owned by root or
/// this account, but the final directory may not be shared, and the logical
/// path must resolve to exactly where the walk ended.
fn inspect(
    host: &impl Host,
    logical: &Path,
    uid: u32,
    allow_missing: bool,
) -> Result<Resolved, Refused> {
    let root = host.lstat(Path::new("/"))?.ok_or(Refused)?;
    if root.kind != Kind::Directory || root.uid != 0 {
        return Err(Refused);
    }
    host.access(Path::new("/"), Access::Execute)?;
    let mut stack: Vec<(PathBuf, Node)> = vec![(PathBuf::from("/"), root)];
    let mut links = 0usize;
    let runtime_dir = runtime_dir_of(uid);
    let mut volatile = volatile_path(logical, &runtime_dir);
    let missing = walk_parts(
        host,
        &components(logical),
        uid,
        allow_missing,
        &mut stack,
        &mut links,
        &mut volatile,
    )?;
    let (directory, node) = stack.pop().ok_or(Refused)?;
    if let Some(missing) = missing {
        return Ok(Resolved {
            directory: missing,
            info: None,
            ancestor: (directory, node),
            volatile,
        });
    }
    // The final lookup directory may not be shared, and the logical path
    // must resolve to exactly where the walk ended.
    if node.shared() || host.realpath(logical)? != directory {
        return Err(Refused);
    }
    Ok(Resolved {
        ancestor: (directory.clone(), node),
        directory,
        info: Some(node),
        volatile,
    })
}

/// The walk itself. `stack` is the chain walked so far, root first; each
/// link pushes its target's components in place of the link, `..` pops.
/// `Ok(Some(missing))` when a component is absent and that is allowed (the
/// physical path of what is missing); `Ok(None)` when every component was
/// walked and the top of `stack` is the answer.
fn walk_parts(
    host: &impl Host,
    parts: &[OsString],
    uid: u32,
    allow_missing: bool,
    stack: &mut Vec<(PathBuf, Node)>,
    links: &mut usize,
    volatile: &mut bool,
) -> Result<Option<PathBuf>, Refused> {
    let runtime_dir = runtime_dir_of(uid);
    for (index, name) in parts.iter().enumerate() {
        if name.is_empty() || name == "." {
            continue;
        }
        if name == ".." {
            if stack.len() > 1 {
                stack.pop();
            }
            continue;
        }
        let (parent, _) = stack.last().cloned().ok_or(Refused)?;
        let directory = parent.join(name);
        // procfs magic links such as `self/cwd` resolve in the caller's
        // context, which need not be the user manager's.
        if !path_text(&directory) || contains("/proc", &directory) {
            return Err(Refused);
        }
        *volatile |= volatile_path(&directory, &runtime_dir);
        let node = match host.lstat(&directory)? {
            Some(node) => node,
            // A missing component ends the walk where it is.
            None if allow_missing => {
                let missing = joined(&parent, &parts[index..]);
                if !path_text(&missing) {
                    return Err(Refused);
                }
                *volatile |= volatile_path(&missing, &runtime_dir);
                return Ok(Some(missing));
            }
            None => return Err(Refused),
        };
        if !node.trusted(uid) {
            return Err(Refused);
        }
        if node.kind == Kind::Link {
            *links += 1;
            if *links > MAX_LINKS {
                return Err(Refused);
            }
            let target = host.readlink(&directory)?;
            if !link_text_ok(&target) {
                return Err(Refused);
            }
            if target.first() == Some(&b'/') {
                stack.truncate(1);
            }
            // A link's target must exist: a dangling link is not a missing
            // registry suffix.
            let followed = walk_parts(
                host,
                &components(Path::new(OsStr::from_bytes(&target))),
                uid,
                false,
                stack,
                links,
                volatile,
            )?;
            if followed.is_some() {
                return Err(Refused);
            }
            continue;
        }
        if node.kind != Kind::Directory {
            return Err(Refused);
        }
        host.access(&directory, Access::Execute)?;
        stack.push((directory, node));
    }
    Ok(None)
}

/// Whether the logical path names a unit location rather than the
/// manager's runtime state (`user.control`, `transient`, `generator`).
fn is_unit_location(logical: &Path) -> bool {
    let bytes = logical.as_os_str().as_encoded_bytes();
    ![
        "/systemd/user.control",
        "/systemd/transient",
        "/systemd/generator",
        "/systemd/generator.early",
        "/systemd/generator.late",
    ]
    .iter()
    .any(|suffix| bytes.ends_with(suffix.as_bytes()))
}

/// One entry read, against the fixed bound.
fn count(remaining: &mut usize) -> Result<(), Refused> {
    *remaining = remaining.checked_sub(1).ok_or(Refused)?;
    Ok(())
}

/// The manager's lookup directories and what they hold, read once. Every
/// lookup is inspected (a missing one is allowed), every existing one is
/// listed, and anything that is not a plain, owner-private unit in exactly
/// one directory refuses the whole snapshot.
fn snapshot(host: &impl Host, uid: u32) -> Result<Snapshot, Refused> {
    let mut entries = Vec::with_capacity(MAX_LOOKUPS);
    for logical in unit_path(host, uid)? {
        let resolved = inspect(host, &logical, uid, true)?;
        entries.push(Entry { logical, resolved });
    }
    let mut remaining = MAX_ENTRIES;
    let mut registered: Option<PathBuf> = None;
    let mut has_managed_units = false;
    let mut scanned: Vec<PathBuf> = Vec::new();
    for entry in &entries {
        if entry.resolved.info.is_none() || scanned.contains(&entry.resolved.directory) {
            continue;
        }
        scanned.push(entry.resolved.directory.clone());
        for name in host.entries(&entry.resolved.directory)? {
            count(&mut remaining)?;
            let unit = managed_unit(&name);
            if unit || reservation(&name) {
                // Classify by the reserved name. Exact unit content belongs to
                // the manager's existing verifier. A mask/foreign file is a conflict.
                let file = entry.resolved.directory.join(OsStr::from_bytes(&name));
                let info = host.lstat(&file)?.ok_or(Refused)?;
                if info.kind != Kind::File || info.uid != uid || info.mode & 0o022 != 0 {
                    return Err(Refused);
                }
                if unit {
                    host.access(&file, Access::Read)?;
                    has_managed_units = true;
                }
                if registered
                    .as_ref()
                    .is_some_and(|other| *other != entry.resolved.directory)
                {
                    return Err(Refused);
                }
                registered = Some(entry.resolved.directory.clone());
            } else if override_name(&name) || target_directory(&name) {
                // Even empty shared directories can acquire overrides after inspection.
                inspect_supplement(host, uid, &entry.resolved.directory, &name, &mut remaining)?;
            }
        }
    }
    Ok(Snapshot {
        entries,
        registered,
        has_managed_units,
    })
}

/// One name: `anywhere-device-<64 lower-case hex>` followed by `.service`,
/// `-tls.service` or `-tls.timer`.
///
/// `pub(super)`: `http::install_management::systemd_facts::show` admits a unit
/// name by this same rule before it asks the manager anything about it.
pub(super) fn managed_unit(name: &[u8]) -> bool {
    static PATTERN: OnceLock<Regex> = OnceLock::new();
    text_of(name).is_some_and(|text| {
        PATTERN
            .get_or_init(|| {
                Regex::new(r"^anywhere-device-[a-f0-9]{64}(?:\.service|-tls\.(?:service|timer))$")
                    .expect(FIXED)
            })
            .is_match(text)
    })
}

/// `.anywhere-device-<64 hex>.replacing`: the installer's reservation.
fn reservation(name: &[u8]) -> bool {
    static PATTERN: OnceLock<Regex> = OnceLock::new();
    text_of(name).is_some_and(|text| {
        PATTERN
            .get_or_init(|| Regex::new(r"^\.anywhere-device-[a-f0-9]{64}\.replacing$").expect(FIXED))
            .is_match(text)
    })
}

/// A drop-in directory, or a dependency directory of this account's units.
fn override_name(name: &[u8]) -> bool {
    static PATTERN: OnceLock<Regex> = OnceLock::new();
    text_of(name).is_some_and(|text| {
        PATTERN
            .get_or_init(|| {
                Regex::new(
                    r"^(?:(?:service|timer)\.d|(?:anywhere-|anywhere-device-|anywhere-device-[a-f0-9]{64}(?:-|-tls)?)\.(?:service|timer)\.(?:d|requires|wants|upholds))$",
                )
                .expect(FIXED)
            })
            .is_match(text)
    })
}

/// `default.target.d`, `default.target.wants`, `timers.target.d`,
/// `timers.target.wants`.
fn target_directory(name: &[u8]) -> bool {
    static PATTERN: OnceLock<Regex> = OnceLock::new();
    text_of(name).is_some_and(|text| {
        PATTERN
            .get_or_init(|| Regex::new(r"^(?:default|timers)\.target\.(?:d|wants)$").expect(FIXED))
            .is_match(text)
    })
}

fn text_of(bytes: &[u8]) -> Option<&str> {
    std::str::from_utf8(bytes).ok()
}

/// A drop-in, dependency or target directory: a managed unit's dependency
/// directory must be empty; a managed wants link must lead to a verified
/// fragment.
fn inspect_supplement(
    host: &impl Host,
    uid: u32,
    directory: &Path,
    name: &[u8],
    remaining: &mut usize,
) -> Result<(), Refused> {
    let file = directory.join(OsStr::from_bytes(name));
    let resolved = inspect(host, &file, uid, true)?;
    if resolved.info.is_none() {
        return Err(Refused);
    }
    let name = std::str::from_utf8(name).map_err(|_| Refused)?;
    let managed_dependencies = [".requires", ".wants", ".upholds"]
        .iter()
        .find_map(|suffix| name.strip_suffix(suffix))
        .is_some_and(|stem| managed_unit(stem.as_bytes()));
    let target_wants = target_directory(name.as_bytes()) && name.ends_with(".wants");
    if !managed_dependencies && !target_wants {
        return Ok(());
    }
    for item in host.entries(&resolved.directory)? {
        // These entries add dependencies without appearing in DropInPaths.
        if managed_dependencies {
            return Err(Refused);
        }
        count(remaining)?;
        if managed_unit(&item) {
            inspect_wants_link(host, uid, &resolved.directory, &item)?;
        }
    }
    Ok(())
}

/// One wants link: a link owned by this account or root, leading by a
/// verified chain to a same-named, owner-private ordinary file of this
/// account.
fn inspect_wants_link(
    host: &impl Host,
    uid: u32,
    directory: &Path,
    name: &[u8],
) -> Result<(), Refused> {
    let file = directory.join(OsStr::from_bytes(name));
    let info = host.lstat(&file)?.ok_or(Refused)?;
    if info.kind != Kind::Link || !info.trusted(uid) {
        return Err(Refused);
    }
    let target = host.readlink(&file)?;
    let basename = target
        .iter()
        .rposition(|&byte| byte == b'/')
        .map_or(target.as_slice(), |at| &target[at + 1..]);
    if !link_text_ok(&target) || target.last() == Some(&b'/') || basename != name {
        return Err(Refused);
    }
    // Preserve any `..` until the walk has checked every directory traversed by the link.
    let parent = target
        .iter()
        .rposition(|&byte| byte == b'/')
        .map_or(OsString::from("."), |at| {
            OsString::from_vec(target[..at].to_vec())
        });
    let parent = if target.first() == Some(&b'/') {
        PathBuf::from(parent)
    } else {
        directory.join(parent)
    };
    let resolved = inspect(host, &parent, uid, true)?;
    if resolved.info.is_none() {
        return Err(Refused);
    }
    let fragment = resolved.directory.join(OsStr::from_bytes(name));
    let source = host.lstat(&fragment)?.ok_or(Refused)?;
    if source.kind != Kind::File
        || source.uid != uid
        || source.mode & 0o022 != 0
        || host.realpath(&file)? != fragment
    {
        return Err(Refused);
    }
    Ok(())
}

/// The installer's choice for a fresh registration: the registered
/// directory when there is one (it must be writable), else the first
/// persistent, writable directory in the manager's order, preferring one
/// that is not the XDG config default. `Ok(None)` is "no usable registry";
/// every other failure refuses.
fn select(
    host: &impl Host,
    snapshot: &Snapshot,
    uid: u32,
    account_home: &Path,
) -> Result<Option<PathBuf>, Refused> {
    let Some(registered) = snapshot.registered.as_deref() else {
        return select_unregistered(host, snapshot, uid, account_home);
    };
    for entry in snapshot.entries.iter().filter(|entry| {
        entry.resolved.directory == registered
            && entry.resolved.info.is_some()
            && is_unit_location(&entry.logical)
    }) {
        if can_write(host, entry, uid)? {
            return Ok(Some(entry.resolved.directory.clone()));
        }
    }
    Err(Refused)
}

fn select_unregistered(
    host: &impl Host,
    snapshot: &Snapshot,
    uid: u32,
    account_home: &Path,
) -> Result<Option<PathBuf>, Refused> {
    // The persistent control path in the default lookup order shares the
    // manager's XDG_CONFIG_HOME, even when SSH reports a different environment.
    let config_default = account_home.join(".config/systemd/user");
    let mut eligible: Vec<&Entry> = Vec::new();
    for entry in &snapshot.entries {
        if entry
            .logical
            .as_os_str()
            .as_encoded_bytes()
            .ends_with(b"/systemd/user")
            && can_write(host, entry, uid)?
        {
            eligible.push(entry);
        }
    }
    let is_config = |entry: &Entry| {
        entry.logical == config_default
            || entry.resolved.directory == config_default
            || snapshot.entries.iter().any(|other| {
                let mut control = entry.logical.as_os_str().to_owned();
                control.push(".control");
                other.logical == control
            })
    };
    Ok(eligible
        .iter()
        .find(|entry| !is_config(entry))
        .or_else(|| eligible.first())
        .map(|entry| entry.resolved.directory.clone()))
}

/// Whether a directory is this account's own, lies outside every volatile
/// tree and filesystem, and the account may write to and search it.
fn can_write(host: &impl Host, entry: &Entry, uid: u32) -> Result<bool, Refused> {
    if !owned_and_persistent(host, entry, uid)? {
        return Ok(false);
    }
    match host.access(&entry.resolved.ancestor.0, Access::WriteExecute) {
        Ok(()) => Ok(true),
        Err(error) if denied(&error) => Ok(false),
        Err(_) => Err(Refused),
    }
}

/// A read-only location is not a failure: the installer would skip it.
fn denied(error: &std::io::Error) -> bool {
    error.raw_os_error().is_some_and(|code| {
        [Errno::ACCESS, Errno::PERM, Errno::ROFS].contains(&Errno::from_raw_os_error(code))
    })
}

/// Whether a directory is this account's own and lies outside every volatile
/// tree and filesystem. A missing directory is judged by the directory it
/// would be created under.
fn owned_and_persistent(host: &impl Host, entry: &Entry, uid: u32) -> Result<bool, Refused> {
    if entry.resolved.ancestor.1.uid != uid || entry.resolved.volatile {
        return Ok(false);
    }
    Ok(!volatile_filesystem(
        host.filesystem(&entry.resolved.ancestor.0)?,
    ))
}

/// The manager's lookup directories, each an absolute path, deduplicated in
/// the manager's order.
fn unit_path(host: &impl Host, uid: u32) -> Result<Vec<PathBuf>, Refused> {
    let lookups = host.unit_path(uid).ok_or(Refused)?;
    if lookups.len() > MAX_LOOKUPS {
        return Err(Refused);
    }
    let mut seen: Vec<PathBuf> = Vec::with_capacity(lookups.len());
    for logical in lookups {
        let path = absolute_path(&logical).ok_or(Refused)?;
        if !seen.contains(&path) {
            seen.push(path);
        }
    }
    Ok(seen)
}

/// `registryAbsolutePath`: text, under the limit, no control character,
/// absolute, no `..` component, each component under the name limit, then
/// resolved the way `path.resolve` does.
fn absolute_path(text: &str) -> Option<PathBuf> {
    if !path_text_str(text)
        || !text.starts_with('/')
        || text
            .split('/')
            .any(|part| part == ".." || part.len() > MAX_NAME_BYTES)
    {
        return None;
    }
    let parts: Vec<OsString> = text
        .split('/')
        .filter(|part| !part.is_empty() && *part != ".")
        .map(OsString::from)
        .collect();
    Some(joined(Path::new("/"), &parts))
}

/// The one reply shape accepted from `get-property`: `{"type":"as","data":
/// [...]}`.
fn parse_reply(reply: &[u8]) -> Option<Vec<String>> {
    #[derive(Deserialize)]
    struct Reply {
        #[serde(rename = "type")]
        kind: String,
        data: Vec<String>,
    }
    let reply: Reply = serde_json::from_slice(reply).ok()?;
    (reply.kind == "as").then_some(reply.data)
}

/// The host as it really is.
struct System;

impl Host for System {
    fn uid(&self) -> Option<(u32, u32)> {
        // Only a Linux host has a systemd user manager to ask. Anywhere else
        // there is nothing to prove, and the default is the answer.
        if !cfg!(target_os = "linux") {
            return None;
        }
        Some((
            rustix::process::getuid().as_raw(),
            rustix::process::geteuid().as_raw(),
        ))
    }

    fn login_home(&self, uid: u32) -> Option<PathBuf> {
        let uid = uid.to_string();
        let reply = run_tool(
            GETENT,
            &["passwd", &uid],
            MAX_LINE_BYTES,
            &[],
            SHORT_TOOL_LIMIT,
        )
        .ok()?;
        let line = std::str::from_utf8(&reply).ok()?;
        let fields: Vec<&str> = line.trim_end().split(':').collect();
        if fields.len() != 7 || fields[2] != uid || !Path::new(fields[5]).is_absolute() {
            return None;
        }
        Some(PathBuf::from(fields[5]))
    }

    fn realpath(&self, path: &Path) -> std::io::Result<PathBuf> {
        std::fs::canonicalize(path)
    }

    fn lstat(&self, path: &Path) -> std::io::Result<Option<Node>> {
        match statat(CWD, path, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => Ok(Some(node_of(&stat))),
            // The one absence the filesystem reports.
            Err(error) if error == Errno::NOENT => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn readlink(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        Ok(readlinkat(CWD, path, Vec::new())?.to_bytes().to_vec())
    }

    fn access(&self, path: &Path, access: Access) -> std::io::Result<()> {
        accessat(CWD, path, access.flags(), AtFlags::EACCESS).map_err(Into::into)
    }

    fn filesystem(&self, path: &Path) -> std::io::Result<u64> {
        Ok(statfs(path)?.f_type as u64)
    }

    fn entries(&self, path: &Path) -> std::io::Result<Vec<Vec<u8>>> {
        // Read-only, a directory, never through a link, and not inherited.
        let handle = openat(
            CWD,
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let mut names = Vec::new();
        for entry in Dir::read_from(&handle)? {
            let entry = entry?;
            let name = entry.file_name().to_bytes();
            if name != b"." && name != b".." {
                if names.len() == MAX_ENTRIES {
                    return Err(ErrorKind::InvalidData.into());
                }
                names.push(name.to_vec());
            }
        }
        Ok(names)
    }

    fn name_owner(&self, uid: u32) -> Option<Answer> {
        match run_tool(
            BUSCTL,
            NAME_OWNER_ARGUMENTS,
            MAX_LINE_BYTES,
            &bus_env(uid),
            SHORT_TOOL_LIMIT,
        ) {
            Ok(reply) => match reply.trim_ascii() {
                b"b true" => Some(Answer::Owned),
                b"b false" => Some(Answer::Unowned),
                _ => None,
            },
            Err(ToolError::Missing) => Some(Answer::ToolMissing),
            Err(ToolError::Failed) => None,
        }
    }

    fn unit_path(&self, uid: u32) -> Option<Vec<String>> {
        let environment = bus_env(uid);
        let owner_reply = run_tool(BUSCTL, GET_OWNER_ARGUMENTS, MAX_LINE_BYTES, &environment, SHORT_TOOL_LIMIT).ok()?;
        let owner = unique_bus_name(&owner_reply)?;
        let arguments = [
            "--user", "--json=short", "get-property", owner,
            "/org/freedesktop/systemd1", "org.freedesktop.systemd1.Manager", "UnitPath",
        ];
        let reply = run_tool(BUSCTL, &arguments, MAX_REPLY_BYTES, &environment, LONG_TOOL_LIMIT).ok()?;
        parse_reply(&reply)
    }
}

impl Access {
    /// The `access(2)` bits of one request.
    fn flags(self) -> fs::Access {
        let mut flags = fs::Access::empty();
        if matches!(self, Access::Execute | Access::WriteExecute) {
            flags |= fs::Access::EXEC_OK;
        }
        if matches!(self, Access::WriteExecute) {
            flags |= fs::Access::WRITE_OK;
        }
        if matches!(self, Access::Read) {
            flags |= fs::Access::READ_OK;
        }
        flags
    }
}

fn node_of(stat: &Stat) -> Node {
    let kind = FileType::from_raw_mode(stat.st_mode);
    Node {
        uid: stat.st_uid,
        mode: (stat.st_mode & 0o7777) as u32,
        kind: if kind.is_dir() {
            Kind::Directory
        } else if kind.is_file() {
            Kind::File
        } else if kind.is_symlink() {
            Kind::Link
        } else if kind.is_socket() {
            Kind::Socket
        } else {
            Kind::Other
        },
    }
}

/// The environment of the bus tools: the fixed one plus the account's own
/// runtime directory and bus address, both fixed for the UID and never read
/// from this process's environment.
///
/// `pub(super)`: the management `show` runs its tool under this same verified
/// user-bus environment, so there is exactly one definition of it.
pub(super) fn bus_env(uid: u32) -> Vec<(OsString, OsString)> {
    let runtime = format!("/run/user/{uid}");
    tool_env(&[
        ("XDG_RUNTIME_DIR", OsString::from(&runtime)),
        (
            "DBUS_SESSION_BUS_ADDRESS",
            OsString::from(format!("unix:path={runtime}/bus")),
        ),
    ])
}

fn tool_env(extra: &[(&str, OsString)]) -> Vec<(OsString, OsString)> {
    TOOL_ENV
        .iter()
        .map(|(key, value)| (OsString::from(key), OsString::from(value)))
        .chain(
            extra
                .iter()
                .map(|(key, value)| (OsString::from(key), value.clone())),
        )
        .collect()
}

/// Why a tool did not answer.
///
/// `pub(super)`: shared with the management `show`, which runs through the
/// same runner and reports the same two reasons.
pub(super) enum ToolError {
    /// The tool is not installed.
    Missing,
    /// Anything else: it ran and failed, did not finish in time, or wrote
    /// more than its reply may hold.
    Failed,
}

/// Run one tool under the fixed environment and fixed arguments, reading at
/// most `limit` bytes of its reply, and stop it at `limit_time`. The tool
/// is found in the fixed `PATH` and nowhere else.
///
/// The registry's contract, unchanged: a tool that exits non-zero has not
/// answered, and its reply is discarded. [`run_tool_status`] is the one
/// other door into the same runner, for a caller that must keep a non-zero
/// exit apart from an unreadable reply.
pub(super) fn run_tool(
    program: &str,
    arguments: &[&str],
    limit: u64,
    environment: &[(OsString, OsString)],
    limit_time: Duration,
) -> Result<Vec<u8>, ToolError> {
    let (success, bytes) = run_tool_status(program, arguments, limit, environment, limit_time)?;
    if success {
        Ok(bytes)
    } else {
        Err(ToolError::Failed)
    }
}

/// The same runner as [`run_tool`], returning the exit status beside the
/// reply instead of discarding the reply on a non-zero exit.
///
/// `pub(super)`: the management `show` goes through it. `systemctl show`
/// called with `inspect = true` in the released program reads its reply even
/// when the tool exits non-zero, so the exit status is a fact to keep, not a
/// reason to throw the reply away. `Err` is only "could not answer at all":
/// missing, stopped at the deadline or the byte bound.
pub(super) fn run_tool_status(
    program: &str,
    arguments: &[&str],
    limit: u64,
    environment: &[(OsString, OsString)],
    limit_time: Duration,
) -> Result<(bool, Vec<u8>), ToolError> {
    let Some(program) = locate(program) else {
        return Err(ToolError::Missing);
    };
    let mut command = Command::new(program);
    command
        .args(arguments)
        .env_clear()
        .envs(tool_env(&[]))
        .envs(environment.iter().cloned())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = command.spawn().map_err(|_| ToolError::Failed)?;
    match collect_tool_reply(&mut child, limit, Instant::now() + limit_time) {
        Ok((success, bytes)) => Ok((success, bytes)),
        Err(_) => {
            stop(&mut child);
            Err(ToolError::Failed)
        }
    }
}

/// Require both EOF and a collected child exit. Neither can extend the
/// deadline. The exit status travels with the bytes so a caller decides what
/// a non-zero exit means for its own tool; this loop decides only that the
/// reply is whole.
fn collect_tool_reply(
    child: &mut Child,
    limit: u64,
    deadline: Instant,
) -> std::io::Result<(bool, Vec<u8>)> {
    let mut stdout = child.stdout.take().ok_or(ErrorKind::BrokenPipe)?;
    let flags = fs::fcntl_getfl(&stdout)?;
    fs::fcntl_setfl(&stdout, flags | OFlags::NONBLOCK)?;
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    let mut eof = false;
    loop {
        if Instant::now() >= deadline {
            return Err(ErrorKind::TimedOut.into());
        }
        if !eof {
            let remaining = limit.saturating_sub(bytes.len() as u64) + 1;
            let available = remaining.min(buffer.len() as u64) as usize;
            match stdout.read(&mut buffer[..available]) {
                Ok(0) => eof = true,
                Ok(count) => {
                    bytes.extend_from_slice(&buffer[..count]);
                    if bytes.len() as u64 > limit {
                        return Err(ErrorKind::InvalidData.into());
                    }
                    continue;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == ErrorKind::WouldBlock => (),
                Err(error) => return Err(error),
            }
        }
        if let Some(status) = child.try_wait()? {
            // The child has exited. A successful exit is returned only once
            // its stdout has reached EOF, so the reply is whole. A non-zero
            // exit is returned AT ONCE with whatever was collected — the
            // same moment the registry's runner has always given up on a
            // failing tool — so a tool that exits non-zero while holding its
            // stdout open never holds this loop to the deadline. The caller
            // decides what the status means for its own tool.
            if eof || !status.success() {
                return Ok((status.success(), bytes));
            }
        }
        thread::sleep(deadline.saturating_duration_since(Instant::now()).min(Duration::from_millis(5)));
    }
}

/// Stop a tool that ran out of time, and collect it.
fn stop(child: &mut std::process::Child) {
    let _ = child.kill();
    let _ = child.wait();
}

/// Where a tool is, the first executable of its name in the fixed `PATH`.
fn locate(program: &str) -> Option<PathBuf> {
    TOOL_PATH.iter().find_map(|directory| {
        let candidate = Path::new(directory).join(program);
        accessat(CWD, &candidate, fs::Access::EXEC_OK, AtFlags::EACCESS)
            .ok()
            .map(|()| candidate)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::RefCell,
        collections::{BTreeMap, BTreeSet},
    };

    #[test]
    fn only_a_unique_connection_name_can_address_the_manager() {
        assert_eq!(unique_bus_name(b"s \"\x3a1.32\"\n"), Some(":1.32"));
        for reply in [
            &b"s \"org.freedesktop.systemd1\""[..],
            b"s \":1..32\"",
            b"s \":1.3 2\"",
            b"s \":1.32\" extra",
            b"b true",
        ] {
            assert_eq!(unique_bus_name(reply), None);
        }
    }

    #[test]
    fn a_helper_reply_requires_successful_exit_complete_output_and_a_size_bound() {
        let run = |script, limit| run_tool("sh", &["-c", script], limit, &[], SHORT_TOOL_LIMIT);
        assert_eq!(run("printf reply; exec 1>&-; exit 0", 5).ok().as_deref(), Some(b"reply".as_slice()));
        assert!(matches!(run("printf reply; exit 9", 5), Err(ToolError::Failed)));
        assert!(matches!(run("printf reply", 4), Err(ToolError::Failed)));
    }

    const UID: u32 = 1001;
    const HOME: &str = "/home/member";
    const PACKAGE: &str = "/home/member/.local/share/anywhere-device-runtime";
    const CONFIG: &str = "/home/member/.config/systemd/user";
    const DATA: &str = "/home/member/.local/share/systemd/user";
    const RUNTIME: &str = "/run/user/1001";
    const STEM: &str =
        "anywhere-device-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const UNIT: &str =
        "anywhere-device-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.service";
    const OTHER: &str =
        "anywhere-device-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.service";

    /// One node of the modelled host.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Fixture {
        uid: u32,
        mode: u32,
        kind: Kind,
        link: Option<Vec<u8>>,
    }

    /// A Linux host modelled as a table of nodes, the way the Node baseline's
    /// `registryFixture` models owners, permissions, mounts and links without
    /// depending on the test runner's account or touching a real systemd
    /// directory. Nothing here can write to the disk.
    struct Model {
        uid: (u32, u32),
        nodes: BTreeMap<PathBuf, Fixture>,
        /// Filesystem type at a path; ancestors are searched like `statfs`.
        fs_types: BTreeMap<PathBuf, u64>,
        /// Paths whose lookup fails with `EACCES`.
        denied_lookup: BTreeSet<PathBuf>,
        /// Paths whose access with that right fails with `EACCES`.
        denied_access: BTreeSet<(PathBuf, Access)>,
        /// Paths on a read-only mount: `W_OK` fails with `EROFS`.
        read_only: BTreeSet<PathBuf>,
        login_home: Option<PathBuf>,
        /// What `realpath` answers for the login home.
        canonical_login: PathBuf,
        owner: Option<Answer>,
        unit_path: Option<Vec<String>>,
        calls: RefCell<Vec<&'static str>>,
    }

    impl Model {
        /// A host with a manager: the account's runtime directory and bus
        /// socket are there, the login home is the home, the name is owned.
        fn managed(lookups: &[&str]) -> Self {
            let mut model = Self {
                uid: (UID, UID),
                nodes: BTreeMap::new(),
                fs_types: BTreeMap::new(),
                denied_lookup: BTreeSet::new(),
                denied_access: BTreeSet::new(),
                read_only: BTreeSet::new(),
                login_home: Some(HOME.into()),
                canonical_login: HOME.into(),
                owner: Some(Answer::Owned),
                unit_path: Some(lookups.iter().map(|lookup| lookup.to_string()).collect()),
                calls: RefCell::new(Vec::new()),
            };
            model.dir("/", 0o755, 0);
            model.dir(HOME, 0o700, UID);
            model.dir(RUNTIME, 0o700, UID);
            model.socket(&format!("{RUNTIME}/bus"), UID);
            model
        }

        fn put(&mut self, path: impl Into<PathBuf>, fixture: Fixture) {
            let path = path.into();
            // Parents exist, root-owned and unshared, as `put` in the fixture.
            let mut parent = path.parent().map(Path::to_path_buf);
            while let Some(directory) =
                parent.filter(|directory| !self.nodes.contains_key(directory))
            {
                self.nodes.insert(
                    directory.clone(),
                    Fixture {
                        uid: 0,
                        mode: 0o755,
                        kind: Kind::Directory,
                        link: None,
                    },
                );
                parent = directory.parent().map(Path::to_path_buf);
            }
            self.nodes.insert(path, fixture);
        }

        fn dir(&mut self, path: &str, mode: u32, owner: u32) {
            self.put(
                path,
                Fixture {
                    uid: owner,
                    mode,
                    kind: Kind::Directory,
                    link: None,
                },
            );
        }

        fn file(&mut self, path: &str, mode: u32, owner: u32) {
            self.put(
                path,
                Fixture {
                    uid: owner,
                    mode,
                    kind: Kind::File,
                    link: None,
                },
            );
        }

        fn link(&mut self, path: &str, target: &[u8], owner: u32) {
            self.put(
                path,
                Fixture {
                    uid: owner,
                    mode: 0o777,
                    kind: Kind::Link,
                    link: Some(target.to_vec()),
                },
            );
        }

        fn socket(&mut self, path: &str, owner: u32) {
            self.put(
                path,
                Fixture {
                    uid: owner,
                    mode: 0o600,
                    kind: Kind::Socket,
                    link: None,
                },
            );
        }

        fn remove(&mut self, path: &str) {
            self.nodes.remove(Path::new(path));
        }

        fn discover(&self) -> Result<PathBuf, ()> {
            discover_with(self, Path::new(HOME), Path::new(PACKAGE)).map_err(|_| ())
        }

        fn calls(&self) -> Vec<&'static str> {
            self.calls.borrow().clone()
        }

        /// The same fixture with an execute-only or shared ancestor allowed:
        /// the account branch trusts root-owned and shared ancestors.
        fn account_tree(&mut self) {
            self.dir("/data", 0o777, 0);
            self.link("/app", b"/data/app", 0);
            self.dir("/data/app", 0o755, 0);
            self.dir("/data/app/member", 0o700, UID);
            self.dir("/data/app/member/.local", 0o775, UID);
            self.dir("/data/app/member/.local/share", 0o775, UID);
        }
    }

    impl Host for Model {
        fn uid(&self) -> Option<(u32, u32)> {
            Some(self.uid)
        }

        fn login_home(&self, _: u32) -> Option<PathBuf> {
            self.calls.borrow_mut().push("getent");
            self.login_home.clone()
        }

        fn realpath(&self, path: &Path) -> std::io::Result<PathBuf> {
            // The login home resolves to whatever the fixture says it does.
            if self.login_home.as_deref() == Some(path) {
                return Ok(self.canonical_login.clone());
            }
            // Resolve links the way the fixture does: component by component,
            // counting each link, without requiring the result to exist.
            let mut remaining: Vec<OsString> = components(path);
            let mut current = PathBuf::from("/");
            let mut links = 0usize;
            while let Some(name) = remaining.first().cloned() {
                remaining.remove(0);
                if name.is_empty() || name == "." {
                    continue;
                }
                if name == ".." {
                    current = current
                        .parent()
                        .map(Path::to_path_buf)
                        .unwrap_or_else(|| PathBuf::from("/"));
                    continue;
                }
                let next = current.join(&name);
                match self.nodes.get(&next) {
                    Some(Fixture {
                        kind: Kind::Link,
                        link: Some(target),
                        ..
                    }) => {
                        links += 1;
                        if links > MAX_LINKS {
                            return Err(Errno::LOOP.into());
                        }
                        if target.first() == Some(&b'/') {
                            current = PathBuf::from("/");
                        }
                        let mut head = components(Path::new(OsStr::from_bytes(target)));
                        head.extend(remaining);
                        remaining = head;
                    }
                    Some(_) => current = next,
                    None => current = next,
                }
            }
            Ok(current)
        }

        fn lstat(&self, path: &Path) -> std::io::Result<Option<Node>> {
            if self.denied_lookup.contains(path) {
                return Err(Errno::ACCESS.into());
            }
            Ok(self.nodes.get(path).map(|fixture| Node {
                uid: fixture.uid,
                mode: fixture.mode,
                kind: fixture.kind,
            }))
        }

        fn readlink(&self, path: &Path) -> std::io::Result<Vec<u8>> {
            match self.nodes.get(path) {
                Some(Fixture {
                    kind: Kind::Link,
                    link: Some(target),
                    ..
                }) => Ok(target.clone()),
                _ => Err(Errno::INVAL.into()),
            }
        }

        fn access(&self, path: &Path, access: Access) -> std::io::Result<()> {
            if self.denied_access.contains(&(path.to_path_buf(), access)) {
                return Err(Errno::ACCESS.into());
            }
            let fixture = self.nodes.get(path).ok_or_else(|| Errno::NOENT)?;
            // The owner sees the owner bits; anyone else, root included, the
            // other bits.
            let permission = (fixture.mode >> if fixture.uid == self.uid.0 { 6 } else { 0 }) & 0o7;
            let requested = match access {
                Access::Execute => 1,
                Access::Read => 4,
                Access::WriteExecute => 3,
            };
            if permission & requested != requested {
                return Err(Errno::ACCESS.into());
            }
            if matches!(access, Access::WriteExecute) && self.read_only.contains(path) {
                return Err(Errno::ROFS.into());
            }
            Ok(())
        }

        fn filesystem(&self, path: &Path) -> std::io::Result<u64> {
            let mut current = path.to_path_buf();
            loop {
                if let Some(kind) = self.fs_types.get(&current) {
                    return Ok(*kind);
                }
                if current.parent().is_none() {
                    return Ok(0xef53);
                }
                current = current
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| PathBuf::from("/"));
            }
        }

        fn entries(&self, path: &Path) -> std::io::Result<Vec<Vec<u8>>> {
            self.access(path, Access::Read)?;
            self.access(path, Access::Execute)?;
            let mut names: Vec<Vec<u8>> = self
                .nodes
                .keys()
                .filter(|entry| entry.parent() == Some(path))
                .filter_map(|entry| {
                    entry
                        .file_name()
                        .map(|name| name.as_encoded_bytes().to_vec())
                })
                .collect();
            names.sort();
            Ok(names)
        }

        fn name_owner(&self, _: u32) -> Option<Answer> {
            self.calls.borrow_mut().push("NameHasOwner");
            self.owner.clone()
        }

        fn unit_path(&self, _: u32) -> Option<Vec<String>> {
            self.calls.borrow_mut().push("UnitPath");
            self.unit_path.clone()
        }
    }

    /// The fallback is the default under the home, spelled exactly as Node
    /// spells it.
    fn fallback() -> Result<PathBuf, ()> {
        Ok(CONFIG.into())
    }

    const REFUSED: Result<PathBuf, ()> = Err(());

    /// With a manager and nothing registered, the installer's choice is the
    /// first persistent writable directory that is not the XDG config
    /// default. The three tools are asked once each, in order.
    #[test]
    fn an_unregistered_manager_yields_the_installers_choice() {
        let mut model = Model::managed(&[CONFIG, DATA]);
        model.dir(CONFIG, 0o755, UID);
        model.dir(DATA, 0o755, UID);
        assert_eq!(model.discover(), Ok(DATA.into()));
        assert_eq!(model.calls(), ["getent", "NameHasOwner", "UnitPath"]);
        // The package tree is never read on this path.
        assert!(!model.nodes.contains_key(Path::new(PACKAGE)));
    }

    /// A custom XDG data directory is preferred over the config default; a
    /// `.control` companion and a runtime lookup are not candidates; the
    /// custom config path is used when the data path cannot be written —
    /// not writable, read-only mount, or a volatile filesystem.
    // @proves custom-XDG preference
    #[test]
    fn a_custom_xdg_data_directory_is_preferred_and_config_is_its_backup() {
        let configured = "/home/member/custom config/systemd/user";
        let shared = "/export/member/custom data/systemd/user";
        let mut model = Model::managed(&[
            &format!("{configured}.control"),
            configured,
            &format!("{RUNTIME}/systemd/user"),
            shared,
            "/usr/share/systemd/user",
        ]);
        model.dir(&format!("{RUNTIME}/systemd/user"), 0o755, UID);
        model.dir(shared, 0o750, UID);
        model.fs_types.insert(shared.into(), 0x6969);
        assert_eq!(model.discover(), Ok(shared.into()));
        model.dir(shared, 0o550, UID);
        assert_eq!(model.discover(), Ok(configured.into()));
        model.dir(shared, 0o750, UID);
        model.read_only.insert(shared.into());
        assert_eq!(model.discover(), Ok(configured.into()));
        // Nothing was created: the chosen directory is still absent.
        assert!(!model.nodes.contains_key(Path::new(configured)));
    }

    /// A registration wins over the installer's choice, and needs no write
    /// access at all: a read-only registration is still the registry.
    #[test]
    fn an_existing_registration_wins_without_being_written() {
        let mut model = Model::managed(&[CONFIG, DATA]);
        model.dir(DATA, 0o700, UID);
        model.file(&format!("{DATA}/{UNIT}"), 0o400, UID);
        assert_eq!(model.discover(), Ok(DATA.into()));
        model.read_only.insert(DATA.into());
        model.read_only.insert(CONFIG.into());
        assert_eq!(model.discover(), Ok(DATA.into()));
        // Both legacy devices stay in one location.
        model.file(&format!("{DATA}/{OTHER}"), 0o600, UID);
        assert_eq!(model.discover(), Ok(DATA.into()));
    }

    /// Several directories each holding a registration is a conflict.
    #[test]
    fn a_registration_split_over_two_directories_is_refused() {
        let mut model = Model::managed(&[CONFIG, DATA]);
        model.dir(CONFIG, 0o700, UID);
        model.dir(DATA, 0o700, UID);
        model.file(&format!("{CONFIG}/{UNIT}"), 0o600, UID);
        model.file(&format!("{DATA}/{OTHER}"), 0o600, UID);
        assert_eq!(model.discover(), REFUSED);
        // A reservation in a second directory is a split too.
        model.remove(&format!("{DATA}/{OTHER}"));
        model.file(&format!("{DATA}/.{STEM}.replacing"), 0o600, UID);
        assert_eq!(model.discover(), REFUSED);
    }

    /// A pending replacement or a surviving TLS timer pins its directory.
    #[test]
    fn a_reservation_or_tls_timer_pins_its_directory() {
        let mut model = Model::managed(&[CONFIG, DATA]);
        model.dir(CONFIG, 0o700, UID);
        model.dir(DATA, 0o700, UID);
        model.file(&format!("{CONFIG}/.{STEM}.replacing"), 0o600, UID);
        assert_eq!(model.discover(), Ok(CONFIG.into()));
        model.remove(&format!("{CONFIG}/.{STEM}.replacing"));
        // A surviving TLS timer counts as a managed unit: the registration
        // wins without write access.
        model.file(&format!("{CONFIG}/{STEM}-tls.timer"), 0o600, UID);
        assert_eq!(model.discover(), Ok(CONFIG.into()));
        model.remove(&format!("{CONFIG}/{STEM}-tls.timer"));
        // A pinned directory that cannot be written is refused, not skipped.
        model.file(&format!("{CONFIG}/.{STEM}.replacing"), 0o600, UID);
        assert_eq!(model.discover(), Ok(CONFIG.into()));
        model.read_only.insert(CONFIG.into());
        assert_eq!(model.discover(), REFUSED);
    }

    /// Masks and foreign registrations are conflicts, wherever they are.
    #[test]
    fn masks_and_foreign_units_are_refused() {
        let mut model = Model::managed(&[CONFIG, DATA]);
        model.dir(CONFIG, 0o700, UID);
        model.file(&format!("{CONFIG}/{UNIT}"), 0o600, UID);
        assert_eq!(model.discover(), Ok(CONFIG.into()));
        model.remove(&format!("{CONFIG}/{UNIT}"));
        model.link(&format!("{CONFIG}/{UNIT}"), b"/dev/null", UID);
        assert_eq!(model.discover(), REFUSED);
        model.remove(&format!("{CONFIG}/{UNIT}"));
        model.file(&format!("{CONFIG}/{UNIT}"), 0o644, 0);
        assert_eq!(model.discover(), REFUSED, "root-owned");
        model.file(&format!("{CONFIG}/{UNIT}"), 0o620, UID);
        assert_eq!(model.discover(), REFUSED, "group-writable");
        model.file(&format!("{CONFIG}/{UNIT}"), 0o000, UID);
        assert_eq!(model.discover(), REFUSED, "unreadable");
    }

    /// The account branch: shared and root-owned ancestors and a manager
    /// HOME alias are walked, the physical directory is answered, and the
    /// final directory must still be the account's own and unshared.
    #[test]
    fn shared_ancestors_and_a_home_alias_are_walked_to_the_physical_directory() {
        let logical = "/app/member/.local/share/systemd/user";
        let physical = "/data/app/member/.local/share/systemd/user";
        let lower = "/data/app/member/site/systemd/user";
        let mut model = Model::managed(&[logical, lower]);
        model.account_tree();
        assert_eq!(model.discover(), Ok(physical.into()));
        // A registered physical directory is found through the alias.
        model.dir(physical, 0o700, UID);
        model.file(&format!("{physical}/{UNIT}"), 0o400, UID);
        model.link(
            &format!("{physical}/default.target.wants/{UNIT}"),
            format!("/app/member/.local/share/systemd/user/{UNIT}").as_bytes(),
            UID,
        );
        assert_eq!(model.discover(), Ok(physical.into()));
        assert_eq!(
            model.nodes.get(Path::new("/data")).map(|node| node.mode),
            Some(0o777),
            "nothing was changed"
        );
    }

    /// A shared actual lookup directory, or a shared supplement directory,
    /// refuses: the final directory is never shared, whoever owns it.
    #[test]
    fn a_shared_lookup_directory_is_refused() {
        let lower = "/home/member/site/systemd/user";
        for supplement in [
            "",
            &format!("{UNIT}.d"),
            &format!("{UNIT}.wants"),
            "default.target.wants",
        ] {
            let mut model = Model::managed(&[CONFIG, lower]);
            model.dir(CONFIG, 0o700, UID);
            model.file(&format!("{CONFIG}/{UNIT}"), 0o600, UID);
            if !supplement.is_empty() {
                model.dir(&format!("{lower}/{supplement}"), 0o775, 0);
            } else {
                model.dir(lower, 0o775, 0);
            }
            assert_eq!(model.discover(), REFUSED, "{supplement:?}");
        }
    }

    /// No manager to ask — no name owner, no bus socket, a login home that is
    /// not this home, a foreign runtime directory — yields the default under
    /// the home, and asks nothing it need not.
    // @proves no-manager fallback
    #[test]
    fn without_a_manager_the_default_under_the_home_is_the_answer() {
        let mut model = Model::managed(&[DATA]);
        model.owner = Some(Answer::Unowned);
        assert_eq!(model.discover(), fallback());
        assert_eq!(model.calls(), ["getent", "NameHasOwner"]);

        let mut model = Model::managed(&[DATA]);
        model.remove(&format!("{RUNTIME}/bus"));
        assert_eq!(model.discover(), fallback());
        assert_eq!(model.calls(), ["getent"]);

        let mut model = Model::managed(&[DATA]);
        model.canonical_login = "/different-login-home".into();
        assert_eq!(model.discover(), fallback());
        assert_eq!(model.calls(), ["getent"]);

        let mut model = Model::managed(&[DATA]);
        model.login_home = None;
        assert_eq!(model.discover(), fallback());
        assert_eq!(model.calls(), ["getent"]);

        let mut model = Model::managed(&[DATA]);
        model.socket(&format!("{RUNTIME}/bus"), 0);
        assert_eq!(
            model.discover(),
            fallback(),
            "a bus socket that is not the account's"
        );
        let mut model = Model::managed(&[DATA]);
        model.dir(RUNTIME, 0o700, 0);
        assert_eq!(
            model.discover(),
            fallback(),
            "a runtime directory that is not the account's"
        );

        let mut model = Model::managed(&[DATA]);
        model.uid = (0, 0);
        assert_eq!(model.discover(), fallback(), "root has no user manager");
        assert_eq!(model.calls(), Vec::<&'static str>::new());
        let mut model = Model::managed(&[DATA]);
        model.uid = (UID, 0);
        assert_eq!(
            model.discover(),
            fallback(),
            "a set-UID process is not the account"
        );
        assert_eq!(model.calls(), Vec::<&'static str>::new());
    }

    /// A missing tool is only "no manager" when no manager is running; a bus
    /// that will not answer, or a manager whose reply is not a unit path
    /// list, cannot be proven and refuses.
    #[test]
    fn a_bus_that_cannot_answer_is_refused_rather_than_guessed() {
        let mut model = Model::managed(&[DATA]);
        model.owner = Some(Answer::ToolMissing);
        assert_eq!(model.discover(), fallback(), "no busctl and no manager");
        assert_eq!(model.calls(), ["getent", "NameHasOwner"]);
        model.socket(&format!("{RUNTIME}/systemd/private"), UID);
        assert_eq!(model.discover(), REFUSED, "no busctl but a private socket");

        for owner in [None, Some(Answer::Owned)] {
            let mut model = Model::managed(&[DATA]);
            model.owner = owner;
            model.unit_path = None;
            assert_eq!(
                model.discover(),
                REFUSED,
                "the manager did not answer ({owner:?})"
            );
        }
    }

    /// An empty or unusable lookup list leaves the physical default under
    /// the home; when that cannot be trusted either, any persistent lookup
    /// directory of the account serves read-only; failing all, a checked,
    /// absent path under the package tree — never created.
    #[test]
    fn the_default_then_a_read_only_lookup_then_the_empty_registry() {
        // The installer's choice comes first: a writable lookup directory
        // is used before the default is even looked at.
        let mut model = Model::managed(&[DATA]);
        model.dir(DATA, 0o700, UID);
        assert_eq!(model.discover(), Ok(DATA.into()));

        // A default under a shared ancestor is still the account's default:
        // the account branch trusts ancestors, and the default is absent.
        let mut model = Model::managed(&[DATA]);
        model.dir(DATA, 0o700, UID);
        model.read_only.insert(DATA.into());
        model.dir("/home/member/.config", 0o775, 0);
        assert_eq!(
            model.discover(),
            fallback(),
            "a shared ancestor of the default is the server's business"
        );

        // A default that cannot be the account's is skipped, and the lookup
        // directory of the account serves read-only.
        let mut model = Model::managed(&[DATA]);
        model.dir(DATA, 0o700, UID);
        model.read_only.insert(DATA.into());
        model.dir("/home/member/.config", 0o755, 0);
        model.dir("/home/member/.config/systemd", 0o755, 1002);
        assert_eq!(model.discover(), Ok(DATA.into()));

        // No usable lookup and a default another account could write: a
        // checked, absent path under the package tree, which stays absent.
        let mut model = Model::managed(&["/usr/lib/systemd/user"]);
        model.dir("/usr/lib/systemd/user", 0o755, 0);
        model.dir("/home/member/.local", 0o755, UID);
        model.dir("/home/member/.local/share", 0o755, UID);
        model.dir(PACKAGE, 0o700, UID);
        model.dir(CONFIG, 0o775, UID);
        let empty = format!("{PACKAGE}/.empty-systemd-registry");
        assert_eq!(model.discover(), Ok(empty.clone().into()));
        assert!(
            !model.nodes.contains_key(Path::new(&empty)),
            "nothing is created"
        );
        model.dir(PACKAGE, 0o700, 0);
        assert_eq!(
            model.discover(),
            REFUSED,
            "a package tree that is not the account's"
        );
    }

    /// An alias for the default under the home answers the physical path,
    /// once the installer's choice has nothing to offer.
    #[test]
    fn the_default_is_answered_by_its_physical_path() {
        let physical = "/home/member/config-target/systemd/user";
        let mut model = Model::managed(&["/usr/lib/systemd/user"]);
        model.dir("/usr/lib/systemd/user", 0o755, 0);
        model.dir("/home/member/config-target", 0o755, UID);
        model.link("/home/member/.config", b"config-target", UID);
        assert_eq!(model.discover(), Ok(physical.into()));
    }

    /// Volatile places are never chosen: a runtime lookup, a tmpfs mount
    /// under a persistent-looking name, a `/tmp` alias.
    #[test]
    fn volatile_directories_are_never_chosen() {
        let mut model = Model::managed(&[&format!("{RUNTIME}/systemd/user")]);
        model.dir(&format!("{RUNTIME}/systemd/user"), 0o700, UID);
        assert_eq!(model.discover(), fallback());

        let mut model = Model::managed(&[DATA]);
        model.dir(DATA, 0o700, UID);
        model.fs_types.insert(DATA.into(), 0x0102_1994);
        assert_eq!(model.discover(), fallback(), "tmpfs");

        let tmp = "/tmp/member/systemd/user";
        let mut model = Model::managed(&[DATA]);
        model.dir(tmp, 0o700, UID);
        model.dir("/home/member/.local/share", 0o755, UID);
        // A safe alias into /tmp: five levels up from the alias's parent
        // reach the root, and /tmp is never a persistent location.
        model.link(DATA, b"../../../../../tmp/member/systemd/user", 0);
        assert_eq!(model.discover(), fallback(), "an alias into /tmp");
        // Registered there, it is refused rather than followed.
        model.file(&format!("{tmp}/{UNIT}"), 0o600, UID);
        assert_eq!(model.discover(), REFUSED);
    }

    /// A lookup through procfs would be resolved by the manager in another
    /// process's context; it is refused.
    #[test]
    fn a_lookup_through_procfs_is_refused() {
        let mut model = Model::managed(&[DATA, "/proc/self/cwd/systemd/user"]);
        model.dir(DATA, 0o700, UID);
        model.link("/proc/self", b"500", 0);
        assert_eq!(model.discover(), REFUSED);
    }

    /// A registry inside the Runtime storage tree protects nothing: it is
    /// never chosen, and the default is answered instead.
    #[test]
    fn a_registry_inside_the_storage_tree_is_never_chosen() {
        let inside = "/home/member/.anywhere-device-runtime/systemd/user";
        let mut model = Model::managed(&[&inside]);
        model.dir("/home/member/.anywhere-device-runtime", 0o755, UID);
        model.dir(&inside, 0o755, UID);
        assert_eq!(model.discover(), fallback());
        // Registered there, it is a registration that cannot be trusted.
        model.file(&format!("{inside}/{UNIT}"), 0o600, UID);
        assert_eq!(model.discover(), REFUSED);
    }

    /// Lower-priority and runtime roots are audited: a drop-in directory
    /// that is shared, a managed dependency directory that is not empty, and
    /// a wants link to an unsafe destination all refuse; empty ones and
    /// controlled wants links do not.
    #[test]
    fn supplements_are_audited() {
        let lower = "/usr/local/share/systemd/user";
        for dependencies in [
            format!("{UNIT}.wants"),
            format!("{STEM}-tls.service.requires"),
            format!("{STEM}-tls.timer.upholds"),
        ] {
            let mut model = Model::managed(&[DATA, lower]);
            model.dir(DATA, 0o700, UID);
            model.file(&format!("{DATA}/{UNIT}"), 0o600, UID);
            model.dir(&format!("{lower}/{dependencies}"), 0o755, 0);
            model.link(
                &format!("{lower}/unrelated.service.wants/other.service"),
                b"../other.service",
                0,
            );
            assert_eq!(model.discover(), Ok(DATA.into()), "empty {dependencies}");
            model.link(
                &format!("{lower}/{dependencies}/other.service"),
                b"../other.service",
                0,
            );
            assert_eq!(model.discover(), REFUSED, "an entry inside {dependencies}");
        }
        for name in [
            "default.target.d",
            "timers.target.d",
            "default.target.wants",
            "timers.target.wants",
        ] {
            let target = format!("/etc/anywhere-targets/{name}");
            let mut model = Model::managed(&[DATA, lower]);
            model.dir(DATA, 0o700, UID);
            model.dir(&target, 0o755, 0);
            model.link(&format!("{lower}/{name}"), target.as_bytes(), 0);
            assert_eq!(model.discover(), Ok(DATA.into()), "root-owned {name}");
            // The account branch trusts shared ancestors; the supplement
            // directory itself must still not be shared.
            model.dir("/etc/anywhere-targets", 0o775, 0);
            assert_eq!(
                model.discover(),
                Ok(DATA.into()),
                "a shared ancestor of {name} is the server's business"
            );
            model.dir(&target, 0o775, 0);
            assert_eq!(model.discover(), REFUSED, "a shared {name}");
        }
        // Controlled wants links are accepted.
        let timer = format!("{STEM}-tls.timer");
        let mut model = Model::managed(&[DATA, lower]);
        model.dir(DATA, 0o700, UID);
        model.file(&format!("{DATA}/{UNIT}"), 0o600, UID);
        model.file(&format!("{DATA}/{timer}"), 0o600, UID);
        model.link(
            &format!("{DATA}/default.target.wants/{UNIT}"),
            format!("../{UNIT}").as_bytes(),
            UID,
        );
        model.link(
            &format!("{DATA}/timers.target.wants/{timer}"),
            format!("{DATA}/{timer}").as_bytes(),
            UID,
        );
        assert_eq!(model.discover(), Ok(DATA.into()));
        // A managed wants link to a destination another account can write.
        let outside = "/export/member";
        let mut model = Model::managed(&[DATA, lower]);
        model.dir(DATA, 0o700, UID);
        model.file(&format!("{DATA}/{UNIT}"), 0o600, UID);
        model.dir(outside, 0o775, 0);
        model.file(&format!("{outside}/{UNIT}"), 0o600, UID);
        model.link(
            &format!("{lower}/default.target.wants/{UNIT}"),
            format!("{outside}/{UNIT}").as_bytes(),
            0,
        );
        assert_eq!(model.discover(), REFUSED, "an unsafe wants destination");
    }

    /// The inputs must be physical and canonical: nothing is guessed from a
    /// home or a package root that is not.
    #[test]
    fn inputs_that_are_not_canonical_are_refused() {
        for (home, package) in [
            ("/home/member/", PACKAGE),
            ("/home/./member", PACKAGE),
            ("/", PACKAGE),
            ("home/member", PACKAGE),
            (HOME, "/home/member/.local/share/anywhere-device-runtime/"),
            (
                HOME,
                "/home/member/.local/share/../share/anywhere-device-runtime",
            ),
        ] {
            let model = Model::managed(&[DATA]);
            assert_eq!(
                model.calls(),
                Vec::<&'static str>::new(),
                "nothing is asked of a host whose inputs are not canonical"
            );
            assert_eq!(
                discover_with(&model, Path::new(home), Path::new(package)).map_err(|_| ()),
                Err(()),
                "{home} {package}"
            );
        }
    }

    /// The manager's reply must be a unit path list of the one shape. Each
    /// item is `registryAbsolutePath`: text, absolute, no `..`, components
    /// under the name limit; anything else refuses before a single path is
    /// looked at.
    // @proves UnitPath validation
    #[test]
    fn unit_path_data_must_be_absolute_canonical_and_bounded() {
        let refused = |data: &[&str]| {
            let mut model = Model::managed(&[]);
            model.unit_path = Some(data.iter().map(|item| item.to_string()).collect());
            assert_eq!(model.discover(), REFUSED, "{data:?}");
            assert_eq!(model.calls(), ["getent", "NameHasOwner", "UnitPath"]);
            // Nothing was looked at on the filesystem: every path lookup
            // before the reply is validated is a precondition, not a lookup.
            assert!(!model.nodes.contains_key(Path::new(DATA)));
        };
        refused(&[""]);
        refused(&["relative"]);
        refused(&["/a/../systemd/user"]);
        refused(&["/new\nline"]);
        refused(&["/x/\u{FFFD}"]);
        refused(&[&format!("/{}/systemd/user", "a".repeat(256))]);
        refused(&["/has\\backslash"]);
        let many: Vec<String> = (0..65).map(|index| format!("/x/{index}")).collect();
        let mut model = Model::managed(&[]);
        model.unit_path = Some(many);
        assert_eq!(model.discover(), REFUSED, "65 lookups");
        let many: Vec<String> = (0..64).map(|index| format!("/missing/{index}")).collect();
        model.unit_path = Some(many);
        assert_eq!(model.discover(), fallback(), "64 lookups, none usable");

        // Accepted and normalised the way `path.resolve` does.
        for (text, expected) in [
            ("/a//b/systemd/user", "/a/b/systemd/user"),
            ("/a/./b/systemd/user", "/a/b/systemd/user"),
            ("/a/b/systemd/user/", "/a/b/systemd/user"),
        ] {
            assert_eq!(absolute_path(text), Some(PathBuf::from(expected)), "{text}");
        }
        assert_eq!(absolute_path("/"), Some(PathBuf::from("/")));
    }

    /// The reply shape: `{"type":"as","data":[...]}`, nothing else.
    #[test]
    fn only_a_well_formed_reply_is_a_unit_path_list() {
        assert_eq!(
            parse_reply(br#"{"type":"as","data":["/a","/b"]}"#),
            Some(vec!["/a".to_owned(), "/b".to_owned()])
        );
        assert_eq!(
            parse_reply(b"{\"type\":\"as\",\"data\":[]}\n"),
            Some(Vec::new())
        );
        assert_eq!(
            parse_reply(br#"{"type":"as","data":["/a"],"extra":true}"#).map(|data| data.len()),
            Some(1)
        );
        for reply in [
            &b""[..],
            b"not-json",
            br#"{"type":"s","data":["/a"]}"#,
            br#"{"type":"as","data":"/a"}"#,
            br#"{"type":"as","data":[1]}"#,
            br#"{"data":["/a"]}"#,
            br#"{"type":"as"}"#,
            br#"["/a"]"#,
            br#"{"type":"as","data":["/a",null]}"#,
        ] {
            assert_eq!(
                parse_reply(reply),
                None,
                "{}",
                String::from_utf8_lossy(reply)
            );
        }
        // Over the reply bound the shape is still valid: the bound is the
        // reader's, applied before this ever sees the bytes.
        let big: Vec<String> = (0..2000)
            .map(|index| format!("/very/long/path/{index}/systemd/user"))
            .collect();
        let mut text = br#"{"type":"as","data":"#.to_vec();
        text.extend(serde_json::to_vec(&big).unwrap());
        text.push(b'}');
        assert!(text.len() as u64 > MAX_REPLY_BYTES);
        assert_eq!(parse_reply(&text).map(|data| data.len()), Some(2000));
        // A list the reader let through is still bounded before any lookup.
        let mut model = Model::managed(&[]);
        model.unit_path = parse_reply(&text);
        assert_eq!(model.discover(), REFUSED, "2000 lookups refuse");
    }

    /// Reserved names, classified exactly as the baseline classifies them.
    #[test]
    fn reserved_names_are_classified_exactly() {
        for name in [
            format!("{STEM}.service"),
            format!("{STEM}-tls.service"),
            format!("{STEM}-tls.timer"),
        ] {
            assert!(managed_unit(name.as_bytes()), "{name}");
        }
        for name in [
            format!("{STEM}.timer"),
            format!("{STEM}.socket"),
            format!("{STEM}-tls.path"),
            format!("anywhere-device-{}.service", "A".repeat(64)),
            format!("anywhere-device-{}.service", "a".repeat(63)),
            format!("anywhere-device-{}.service", "a".repeat(65)),
            format!(".{STEM}.service"),
            format!("x{STEM}.service"),
            format!("x.{STEM}.service"),
            "anywhere-device-.service".to_owned(),
        ] {
            assert!(!managed_unit(name.as_bytes()), "{name}");
        }
        assert!(reservation(format!(".{STEM}.replacing").as_bytes()));
        assert!(!reservation(format!("{STEM}.replacing").as_bytes()));
        assert!(!reservation(format!(".{STEM}.replacing.bak").as_bytes()));
        for name in [
            format!("{UNIT}.d"),
            format!("{STEM}-tls.service.requires"),
            format!("{OTHER}.wants"),
            "service.d".to_owned(),
            "timer.d".to_owned(),
            "anywhere-.service.d".to_owned(),
            "anywhere-device-.timer.upholds".to_owned(),
        ] {
            assert!(override_name(name.as_bytes()), "{name}");
        }
        for name in [
            format!("{UNIT}.conf"),
            "unrelated.service.wants".to_owned(),
            "anywhere-device-.socket.d".to_owned(),
            format!("{OTHER}.d/"),
        ] {
            assert!(!override_name(name.as_bytes()), "{name}");
        }
        for name in [
            "default.target.d",
            "default.target.wants",
            "timers.target.d",
            "timers.target.wants",
        ] {
            assert!(target_directory(name.as_bytes()), "{name}");
            assert!(
                !override_name(name.as_bytes()),
                "{name} is not a drop-in of a unit"
            );
        }
        for name in [
            "default.target.requires",
            "multi-user.target.wants",
            "default.target",
        ] {
            assert!(!target_directory(name.as_bytes()), "{name}");
        }
        // A name that is not UTF-8 is no reserved name, and no unit either.
        assert!(!managed_unit(&[0xff, 0xfe]));
        assert!(!override_name(&[0xff]));
    }

    /// Unit locations exclude the manager's own runtime state.
    #[test]
    fn only_unit_locations_are_candidates() {
        for logical in [
            "/home/member/.config/systemd/user.control",
            "/run/user/1001/systemd/transient",
            "/run/user/1001/systemd/generator",
            "/run/user/1001/systemd/generator.early",
            "/run/user/1001/systemd/generator.late",
        ] {
            assert!(!is_unit_location(Path::new(logical)), "{logical}");
        }
        for logical in [
            CONFIG,
            DATA,
            "/etc/systemd/user",
            "/usr/lib/systemd/user",
            "/x/systemd/generatorx",
        ] {
            assert!(is_unit_location(Path::new(logical)), "{logical}");
        }
    }

    /// A path this reader will spell, and one it will not. The baseline
    /// refuses every control character and the replacement character; a
    /// tab or a newline is a control character, and is refused.
    #[test]
    fn path_text_refuses_what_cannot_be_a_path() {
        for text in [
            "/home/member",
            "/with space",
            "/with'quote",
            "/with\"quote\" % and more",
            "/ünïcödé/路径",
        ] {
            assert!(path_text(Path::new(text)), "{text:?}");
        }
        for text in [
            "/with\ttab",
            "/with\nnewline",
            "/x\u{7f}y",
            "/x\u{1f}y",
            "/x\u{FFFD}y",
            "",
        ] {
            assert!(!path_text(Path::new(text)), "{text:?}");
        }
        assert!(
            !path_text(Path::new(&format!("/{}", "a".repeat(4096)))),
            "at the limit"
        );
        assert!(
            path_text(Path::new(&format!("/{}", "a".repeat(4094)))),
            "one under the limit"
        );
        assert!(!path_text(Path::new("/with\\backslash")));
        // The same rules hold for the text of a link.
        assert!(!link_text_ok(b"\xff\xfe"), "not UTF-8");
        assert!(link_text_ok(b"../unit"));
        assert!(!link_text_ok(b""));
    }

    /// Spelling, storage components and containment.
    #[test]
    fn canonical_spelling_storage_components_and_containment() {
        for path in ["/a/b", "/a b/c", "/ünïcödé"] {
            assert!(canonical(Path::new(path)), "{path}");
        }
        // The root is canonical as a spelling, but never as a home or a
        // package root: `canonical` is what refuses it there.
        for path in ["/a/b/", "/a//b", "/a/./b", "/a/../b", "a/b", "", "/a\\b"] {
            assert!(!canonical(Path::new(path)), "{path:?}");
        }
        assert!(sdk_path(Path::new("/home/member/.config/systemd/user")));
        assert!(!sdk_path(Path::new("/")), "the root");
        assert!(!sdk_path(Path::new(
            "/home/member/.anywhere-device-runtime/systemd/user"
        )));
        assert!(
            !sdk_path(Path::new("/x/.anywhere-device-runtime")),
            "the storage directory itself"
        );
        assert!(!sdk_path(Path::new("/with\\backslash")));
        assert!(
            sdk_path(Path::new("/home/member/.anywhere-device-runtime-x/user")),
            "only an exact component"
        );
        assert!(contains("/run", Path::new("/run/user/1001")));
        assert!(contains("/run", Path::new("/run")));
        assert!(!contains("/run", Path::new("/runtime/x")));
        assert!(volatile_path(
            Path::new("/var/run/x"),
            Path::new("/run/user/1001")
        ));
        assert!(volatile_path(
            Path::new("/run/user/1001"),
            Path::new("/run/user/1001")
        ));
        assert!(!volatile_path(
            Path::new("/home/member"),
            Path::new("/run/user/1001")
        ));
        assert!(volatile_filesystem(0x0102_1994));
        assert!(!volatile_filesystem(0xef53), "ext2 stays eligible");
        assert!(!volatile_filesystem(0x6969), "NFS stays eligible");
    }

    /// The real filesystem, through the production `System`: every call
    /// this module makes of rustix answers what the model assumes it does.
    /// The temp dir is reached by its real path, as the production home is.
    #[test]
    fn the_production_host_reads_the_real_filesystem() {
        use std::{
            fs,
            os::unix::fs::{PermissionsExt, symlink},
        };
        let temp = tempfile::Builder::new()
            .prefix("device-systemd-registry-")
            .tempdir()
            .unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let uid = rustix::process::geteuid().as_raw();
        let registry = root.join("registry");
        fs::create_dir(&registry).unwrap();
        fs::set_permissions(&registry, fs::Permissions::from_mode(0o700)).unwrap();

        let existing = inspect(&System, &registry, uid, true).unwrap();
        assert_eq!(existing.directory, registry);
        assert_eq!(
            existing.info.map(|node| (node.uid, node.kind)),
            Some((uid, Kind::Directory))
        );
        assert_eq!(existing.ancestor.0, registry);

        let missing = inspect(&System, &registry.join("missing/child"), uid, true).unwrap();
        assert_eq!(missing.directory, registry.join("missing/child"));
        assert!(missing.info.is_none());
        assert_eq!(missing.ancestor.0, registry);
        assert!(inspect(&System, &registry.join("missing"), uid, false).is_err());

        // A link is followed to its physical directory.
        symlink(&registry, root.join("alias")).unwrap();
        let followed = inspect(&System, &root.join("alias"), uid, true).unwrap();
        assert_eq!(followed.directory, registry);
        assert_eq!(
            System.readlink(&root.join("alias")).unwrap(),
            registry.as_os_str().as_encoded_bytes()
        );

        // A shared final directory, a file in the way, and a foreign owner
        // are each refused by the same walk.
        fs::set_permissions(&registry, fs::Permissions::from_mode(0o775)).unwrap();
        assert!(inspect(&System, &registry, uid, true).is_err(), "shared");
        fs::set_permissions(&registry, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(registry.join("file"), b"x").unwrap();
        assert!(
            inspect(&System, &registry.join("file/child"), uid, true).is_err(),
            "a file in the way"
        );
        assert!(
            inspect(&System, Path::new("/proc/self/cwd"), uid, true).is_err(),
            "procfs"
        );

        // Listing, filesystem type and access.
        let mut names = System.entries(&registry).unwrap();
        names.sort();
        assert_eq!(names, vec![b"file".to_vec()]);
        assert!(System.filesystem(&registry).is_ok());
        assert!(System.access(&registry, Access::WriteExecute).is_ok());
        assert!(
            System
                .access(&registry.join("file"), Access::Execute)
                .is_err(),
            "a file is not searchable"
        );
        assert_eq!(System.lstat(&registry.join("absent")).unwrap(), None);

        // The root is root's.
        assert_eq!(
            System.lstat(Path::new("/")).unwrap().map(|node| node.uid),
            Some(0)
        );
        #[cfg(target_os = "linux")]
        assert_eq!(
            System.uid(),
            Some((rustix::process::getuid().as_raw(), rustix::process::geteuid().as_raw()))
        );
        #[cfg(not(target_os = "linux"))]
        assert_eq!(System.uid(), None);
        // This temporary home cannot match the account's login home.
        assert_eq!(
            discover(&root, &root.join("package")).expect("the fallback path is valid"),
            root.join(".config/systemd/user"),
            "the default under the home is the answer"
        );
        assert!(
            matches!(
                discover(Path::new("/"), &root.join("package")),
                Err(StartupError::RunProfile)
            ),
            "a home that is the root is refused"
        );
        #[cfg(not(target_os = "linux"))]
        {
            assert!(System.login_home(uid).is_none(), "no getent on this host");
            assert_eq!(System.name_owner(uid), Some(Answer::ToolMissing));
            assert_eq!(System.unit_path(uid), None);
        }
    }
}
