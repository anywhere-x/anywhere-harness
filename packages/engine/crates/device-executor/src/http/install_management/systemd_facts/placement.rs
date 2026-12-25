//! The file and enablement facts of ONE managed unit, established on the
//! host — the Rust form of what the released `exactUnit`
//! (`ssh-device-persistent-runtime.ts`) reads from disk and asks the
//! manager, for a host that runs no Node.
//!
//! [`super::unit_facts`] decides a unit's state from BYTES and from file
//! facts a caller hands in as booleans ([`super::FileFacts`]). This module
//! is the caller that establishes those booleans: it opens the unit file,
//! compares the fragment and working directory the manager reported with
//! where the installation says they must be, verifies the enablement link,
//! and asks the manager for the target's `Wants`. It then runs the released
//! rules over the manager's reply with the facts it established — in the
//! released ORDER: every rule before the enablement step
//! ([`super::admitted`]) is decided before the manager is asked about
//! `Wants`, so a unit already refused (46) or already settled (an
//! allowed-missing unit) never surfaces as 43 or 55 because a later
//! question failed.
//!
//! # Read-only, and nothing here is a verb
//!
//! Nothing is written, started, stopped, enabled, disabled or reloaded. The
//! only things that leave this process are two read-only `systemctl show`
//! calls through [`super::show::Runner`] — the unit's sixteen properties,
//! and the target's `Wants` — each with a fixed argument vector. Every file
//! is opened read-only relative to a verified directory descriptor. A stop,
//! a reload, a start: each is a decision a transaction makes on the
//! [`super::Facts`] this module returns, and none of them exists here.
//!
//! # The released order is the contract
//!
//! The steps are the released ones, in the released order, neither relaxed
//! nor narrowed:
//!
//! 1. `stat(unitDir/name)`, then — if it exists — `readPrivate(file)`
//!    compared with the expected `source` (`credentials::released_private_file_at`:
//!    one descriptor, owner-private `0600`, an ordinary file, bounded).
//! 2. `show(name)`: the manager's sixteen properties.
//! 3. `matchesManagedPath(FragmentPath, file)`, and under a data root the
//!    additional `realpath(FragmentPath) === file` the released function
//!    accepts.
//! 4. Under a legacy (account-home) placement, for every unit but the timer:
//!    `matchesManagedPath(WorkingDirectory, placement.state)`.
//! 5. Under a data root, for the service and the timer:
//!    `verifiedEnablementLink(target, name)` and `loadedWants(target, name)`.
//! 6. `unit_facts` over the reply with those facts.
//!
//! # What refuses, and with which status
//!
//! The refusal vocabulary is the released one. [`Refused`] carries the
//! statuses the transaction already maps: 46 for a unit that is not exactly
//! the managed one, 55 for an enablement that disagrees, and the two the
//! released program fails with BEFORE it can say anything about the unit —
//! 52, a registry path that cannot be trusted (`assertPersistentRegistryDirectory`),
//! and 43, a manager that did not answer (`loadedWants`). No variant carries
//! data: a caller learns that the registry could not be trusted, never what
//! was found where.
//!
//! # The unit directory is a fact the transaction establishes
//!
//! WHICH directory holds this account's units is the manager's decision,
//! and `ssh_systemd_registry::discover` is the module that answers it. This
//! module takes the answer as [`Layout::unit_directory`] and holds it to the
//! released `assertPersistentRegistryDirectory`: an absolute, canonical path
//! that walks from the root through directories owned by this account or by
//! root, none of them through a link, the leaf owned by this account and
//! writable by no one else, in no tree whose contents do not survive a
//! reboot. The released rule allows SHARED ANCESTORS (a server-managed
//! `/home`, a sticky `/tmp`-like parent): trust is about who may create or
//! replace the next component, and the leaf is where that stops. Only the
//! leaf directory may not be shared.
//!
//! # The transaction is its caller
//!
//! No `dispatch` of its own: `transaction::switch` supplies the layout, the
//! expected sources and the account's homes, through [`Layout`] and
//! [`Sources`], and receives the [`Facts`] [`verify`] returns.

use std::path::{Component, Path, PathBuf};

use rustix::fs::{AtFlags, FileType, Mode, OFlags, Stat, fstat, openat, statat};
use sha2::{Digest, Sha256};

use super::{
    Admission, Allow, ENABLEMENT, Enablement, Facts, FileFacts, Refused as UnitRefused, Role,
    admitted, enabled_facts,
    show::{NotAsked, NotShown, Runner, Target},
};
use crate::http::credentials::released_private_file_at;

/// 52: a registry path that cannot be trusted. The released
/// `assertPersistentRegistryDirectory` failure.
pub(crate) const UNTRUSTED: u8 = 52;
/// 43: the manager did not answer. The released `loadedWants` failure.
pub(crate) const MANAGER: u8 = 43;
/// The released `readPrivate(file)` bound on a unit file.
const MAX_UNIT_BYTES: u64 = 64 * 1024;
/// One path, in bytes, at which it is no longer a path this reader spells.
const MAX_PATH_BYTES: usize = 4096;
/// One component, in bytes. The released registry's bound.
const MAX_NAME_BYTES: usize = 255;
/// Trees a unit directory may not lie in: their contents do not survive a
/// reboot or are not a real filesystem. The registry's list.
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
/// reboot. The registry's list; network filesystems stay eligible.
const VOLATILE_FILESYSTEMS: [u64; 6] = [
    0x0102_1994, // tmpfs
    0x8584_58f6, // ramfs
    0x9584_58f6, // hugetlbfs
    0x9fa0,      // procfs
    0x6265_6572,
    0x1cd1,
];

/// Every way this module refuses. The released statuses, and nothing else.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// 46 / 55 / an unusable reply: the verdict of [`super::unit_facts`],
    /// passed through unchanged so the transaction maps it as it always has.
    Unit(UnitRefused),
    /// 52: the unit directory, or a directory an enablement link lives in,
    /// cannot be trusted: a link on the way, a leaf another account could
    /// write, a tree whose contents do not survive a reboot, `/proc`.
    Untrusted,
    /// 43: the manager did not answer the `Wants` question (or the tool
    /// could not run). The unit may be perfectly healthy; its enablement is
    /// not known.
    Manager,
    /// The unit's own `show` could not be taken at all: the tool is
    /// missing, did not finish in time, or the reply is not text. Nothing is
    /// known about the unit.
    NotShown(NotShown),
}

impl Refused {
    /// The released status a caller already maps. An unusable `show` reply
    /// is not a verdict about the unit; it is reported with the enablement
    /// status, as [`super::Refused::status`] does. A tool that could not
    /// run at all is the manager not answering: 43.
    pub(crate) fn status(self) -> u8 {
        match self {
            Self::Unit(refused) => refused.status(),
            Self::Untrusted => UNTRUSTED,
            Self::Manager => MANAGER,
            Self::NotShown(NotShown::Unusable) => ENABLEMENT,
            Self::NotShown(_) => MANAGER,
        }
    }
}

impl From<UnitRefused> for Refused {
    fn from(refused: UnitRefused) -> Self {
        Self::Unit(refused)
    }
}

/// The three unit names of ONE installation, derived (never supplied) from
/// its device id, exactly as the released `layout(deviceId)` derives them:
/// `anywhere-device-<sha256(deviceId)>` and the two `-tls` companions.
///
/// There is no constructor from three names. A caller cannot ask about a
/// unit of another device, or mix one device's service with another's
/// timer, because every name here comes from the one device id under the
/// same digest rule the record (`record::layout_name`) and the registry
/// (`managed_unit`) use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Units {
    /// `anywhere-device-<64 lower-case hex>`: the state directory's basename
    /// and the stem of every unit name.
    pub(crate) name: String,
    pub(crate) service: String,
    pub(crate) renew: String,
    pub(crate) timer: String,
}

impl Units {
    /// Derive the three names of the installation for `device_id`. The
    /// device id is held to nothing here: it is whatever the record already
    /// validated, and the digest is over its bytes.
    pub(crate) fn derive(device_id: &str) -> Self {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let mut hex = String::with_capacity(64);
        for byte in Sha256::digest(device_id.as_bytes()) {
            hex.push(DIGITS[(byte >> 4) as usize] as char);
            hex.push(DIGITS[(byte & 0o17) as usize] as char);
        }
        let name = format!("anywhere-device-{hex}");
        Self {
            renew: format!("{name}-tls.service"),
            timer: format!("{name}-tls.timer"),
            service: format!("{name}.service"),
            name,
        }
    }

    /// `serviceOrder(placement)`: the three units an external stop is
    /// measured against, in the released order.
    pub(crate) fn service_order(&self) -> [&str; 3] {
        [&self.timer, &self.renew, &self.service]
    }

    /// The name of the installation's unit in `role`.
    pub(crate) fn unit(&self, role: Role) -> &str {
        match role {
            Role::Service => &self.service,
            Role::Renew => &self.renew,
            Role::Timer => &self.timer,
        }
    }

    /// The role of `name` among these three, and `None` for any other unit.
    /// Read by the tests that pin the mapping; every production caller holds
    /// the `Role` it asked about and reads [`Self::unit`] instead.
    #[cfg(test)]
    pub(crate) fn role(&self, name: &str) -> Option<Role> {
        match name {
            n if n == self.service => Some(Role::Service),
            n if n == self.renew => Some(Role::Renew),
            n if n == self.timer => Some(Role::Timer),
            _ => None,
        }
    }
}

/// Where the installation lives: the homes and roots the released
/// `placement` and `matchesManagedPath` read. Every field is a fact the
/// transaction established before it got here. This module verifies the
/// unit directory and opens files relative to it, and takes the rest as
/// given, because only the transaction knows which account and which data
/// root it is managing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Layout {
    /// `home`: the account's physical home directory, as the released
    /// program's `fs.realpathSync(process.env.HOME)`. The ancestor of every
    /// managed path under a legacy placement, and the tree an expected path
    /// must lie under before an aliased spelling is even considered.
    pub(crate) home: PathBuf,
    /// The login database's home for the uid (`getent passwd`), when it is
    /// spelt differently from `home`. `matchesManagedPath` accepts a
    /// reported path spelt under THIS home when it resolves to the managed
    /// one: an aliased login home. `None` when the login home IS `home`,
    /// and then only the literal spelling is accepted.
    pub(crate) login_home: Option<PathBuf>,
    /// The state directory of this installation, `placement.state`:
    /// `<base>/<name>`. Under a legacy placement the service and the renew
    /// service must run here (`WorkingDirectory`).
    pub(crate) state: PathBuf,
    /// The directory the running user manager loads this account's units
    /// from: `ssh_systemd_registry::discover`'s answer, verified here
    /// against the released `assertPersistentRegistryDirectory`.
    pub(crate) unit_directory: PathBuf,
    /// `placement.dataRoot`: a data-root installation anchors the placement
    /// by the fragment and verifies enablement links; a legacy one anchors
    /// it by the working directory and trusts `UnitFileState`.
    pub(crate) data_root: bool,
}

impl Layout {
    /// The path of one managed unit's file: `path.join(unitDir, name)`.
    fn unit_file(&self, name: &str) -> PathBuf {
        self.unit_directory.join(name)
    }
}

/// The expected unit sources of one installation: the released
/// `unitFiles(placement, artifactDigest)`, already rendered by the
/// transaction for the artifact it verifies against. Each is compared byte
/// for byte with the file on disk; none is adopted from disk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Sources {
    pub(crate) service: Vec<u8>,
    pub(crate) renew: Vec<u8>,
    pub(crate) timer: Vec<u8>,
}

impl Sources {
    fn of(&self, name: &str, units: &Units) -> Option<&[u8]> {
        match name {
            n if n == units.service => Some(&self.service),
            n if n == units.renew => Some(&self.renew),
            n if n == units.timer => Some(&self.timer),
            _ => None,
        }
    }
}

/// The account the installation belongs to: its effective uid, and the
/// filesystem at a path.
///
/// The one thing this module asks of the host beyond files and the manager.
/// The production implementation is the real uid and the real `statfs`; a
/// test supplies its own so no test needs a volatile mount to prove a
/// refusal. Everything else (the walk, the links, the owners) is asked of
/// the real filesystem through [`rustix`], so a test proves it on real
/// directories it creates under a temp dir.
pub(crate) trait Account {
    /// The effective uid every owner check is made against.
    fn euid(&self) -> u32;
    /// The Linux `statfs` magic of the filesystem at `path`. `Err` when the
    /// path cannot be asked; the caller refuses.
    fn filesystem(&self, path: &Path) -> std::io::Result<u64>;
}

/// The real account.
pub(crate) struct System;

impl Account for System {
    fn euid(&self) -> u32 {
        rustix::process::geteuid().as_raw()
    }

    fn filesystem(&self, path: &Path) -> std::io::Result<u64> {
        Ok(rustix::fs::statfs(path)?.f_type as u64)
    }
}

/// Everything one verified unit established on the host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Verified {
    /// The [`Facts`] of [`super::unit_facts`], unchanged.
    pub(crate) facts: Facts,
}

/// Who is asked, and whose installation is verified: the bounded runner
/// both `show` calls go through, the account every owner check is made
/// against, and the uid that fixes the bus environment.
pub(crate) struct Host<'a, R: Runner, A: Account> {
    pub(crate) runner: &'a R,
    pub(crate) account: &'a A,
    pub(crate) uid: u32,
}

/// Establish the facts of one managed unit on the host, under the released
/// rules, and refuse with the released statuses.
///
/// `unit` names which of the installation's three units is asked about, by
/// its [`Role`]; the name itself is derived from `units`, never supplied.
/// `allow` is the released `allow*` set, passed to `unit_facts` unchanged,
/// so the missing, reload and transition semantics are exactly those of
/// [`super::unit_facts`].
pub(crate) fn verify<R: Runner, A: Account>(
    host: &Host<'_, R, A>,
    layout: &Layout,
    units: &Units,
    sources: &Sources,
    unit: Role,
    allow: Allow,
) -> Result<Verified, Refused> {
    let name = units.unit(unit);
    let source = sources
        .of(name, units)
        .ok_or(Refused::Unit(UnitRefused::Mismatch))?;
    // (1) The registry directory, verified and opened once. Every later
    //     look at a file goes through this descriptor.
    let registry = Registry::open(host.account, &layout.unit_directory)?;
    // (2) The unit file: present, an ordinary owner-private file, the source.
    let (exists, matches_source) = registry.unit_file(name, source)?;
    // (3) The manager's reply.
    let shown = super::show::show(host.runner, host.uid, name, unit, &units.service_order())
        .map_err(Refused::NotShown)?;
    // (4) The fragment and the working directory, by the released
    //     `matchesManagedPath`, with the data root's `realpath` branch.
    let file = layout.unit_file(name);
    let mut fragment_is_managed =
        matches_managed_path(layout, shown.fragment_path.as_deref(), &file);
    // The data root's additional branch: `realpathSync.native(info.FragmentPath) === file`.
    // A fragment that cannot be resolved is simply not managed.
    if !fragment_is_managed
        && layout.data_root
        && let Some(reported) = shown.fragment_path.as_deref()
    {
        fragment_is_managed = std::fs::canonicalize(reported).is_ok_and(|real| real == file);
    }
    let working_directory_is_state =
        matches_managed_path(layout, shown.working_directory.as_deref(), &layout.state);
    let files = FileFacts {
        exists,
        matches_source,
        fragment_is_managed,
        working_directory_is_state,
    };
    // (5) Every released rule BEFORE the enablement step, in the released
    //     order: a displaced file, a drop-in, a unit the manager did not load
    //     from the installation's fragment, a pending reload that is not
    //     allowed, a working directory elsewhere, the wrong unit-file state,
    //     an unsettled state — 46 — and the allowed-missing early return.
    //     All of that is decided BEFORE the manager is asked about the
    //     target's `Wants`, exactly as the released `exactUnit` decides it,
    //     so a 46 or an acceptable missing unit is never reported as 43 or
    //     55 because a LATER question failed. `data_root` is the LAYOUT's,
    //     never inferred from whether this unit has an enablement to verify:
    //     a data-root renew service has none and is still exempt from the
    //     working-directory rule.
    let admitted = match admitted(&shown.reply, name, unit, files, layout.data_root, allow)? {
        Admission::Missing(facts) => return Ok(Verified { facts }),
        Admission::Loaded(admitted) => admitted,
    };
    // (6) Enablement, for a data-root service or timer, in the released
    //     order: the link on disk (`verifiedEnablementLink`, 52 or 55), THEN
    //     the manager's loaded `Wants` (`loadedWants`, 43), asked
    //     independently of the link. The renew service has no target under
    //     either placement, and a legacy placement verifies no link at all.
    let enablement = match (
        layout.data_root,
        Target::of(name, &units.service, &units.timer),
    ) {
        (true, Some(target)) => Some(Enablement {
            link_present: registry.enablement_link(target, name, host.account)?,
            manager_wants: super::show::wants(host.runner, host.uid, target, name)
                .map_err(not_asked)?,
        }),
        _ => None,
    };
    // (7) The enablement step and the stop set: the rest of `exactUnit`.
    let facts = enabled_facts(
        admitted,
        unit,
        &units.service_order(),
        layout.data_root,
        enablement,
        allow,
    )?;
    Ok(Verified { facts })
}

/// Map a refused `Wants` question onto this module's refusals. The manager
/// not answering (non-zero exit, a tool that could not run) is 43; a reply
/// that is not text is reported as `unit_facts` reports an unusable reply.
fn not_asked(error: NotAsked) -> Refused {
    match error {
        NotAsked::Unusable => Refused::Unit(UnitRefused::Unusable),
        NotAsked::Manager | NotAsked::ToolMissing | NotAsked::ToolFailed => Refused::Manager,
        // Unreachable by construction: `name` is one of the three derived
        // names, which `managed_unit` admits. Reported as what it would
        // mean: not this installation's unit.
        NotAsked::NotManaged => Refused::Unit(UnitRefused::Mismatch),
    }
}

/// The released `matchesManagedPath(reported, expected)`:
///
/// * `reported === expected` is true;
/// * else, only when `expected` lies under `home`: `reported` must be
///   `expected` spelt under the login home, AND resolve (`realpath`) to
///   `expected` exactly. An aliased login home is the one case accepted;
/// * anything else, and any failure to resolve, is false.
///
/// `None` for `reported` (the manager reported no such path) is false, as
/// the released `undefined === expected` is.
fn matches_managed_path(layout: &Layout, reported: Option<&Path>, expected: &Path) -> bool {
    let Some(reported) = reported else {
        return false;
    };
    if reported == expected {
        return true;
    }
    // `contains(home, expected)`: the expected path must lie under the home.
    if !contains(&layout.home, expected) {
        return false;
    }
    // `checkedLoginHome()`: the login home must be a directory that RESOLVES
    // to the account's home. When it does not, every comparison is false.
    let Some(login_home) = layout.login_home.as_deref() else {
        return false;
    };
    let Ok(real_login) = std::fs::canonicalize(login_home) else {
        return false;
    };
    if real_login != layout.home || !login_home.is_dir() {
        return false;
    }
    let aliased = login_home.join(relative(&layout.home, expected));
    reported == aliased && std::fs::canonicalize(reported).is_ok_and(|real| real == expected)
}

/// Directory containment by components, not a string prefix: `/a/bc` is not
/// inside `/a/b`. Equal paths are contained.
fn contains(root: &Path, candidate: &Path) -> bool {
    let depth = root.components().count();
    candidate.components().count() >= depth
        && candidate.components().take(depth).eq(root.components())
}

/// The components of `path` past those of `from`, joined: `path.relative`
/// for a path under `from`. `from` must be a prefix of `path` by components.
fn relative(from: &Path, path: &Path) -> PathBuf {
    path.components().skip(from.components().count()).collect()
}

/// One node on a walked chain, as the filesystem has it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Node {
    uid: u32,
    mode: u32,
    kind: FileType,
}

impl Node {
    /// Writable by group or others: the registry's `registryDirectoryIsShared`.
    fn shared(&self) -> bool {
        self.mode & 0o022 != 0
    }

    /// Owned by this account or by root: the registry's `registryOwnerIsTrusted`.
    fn trusted(&self, uid: u32) -> bool {
        self.uid == uid || self.uid == 0
    }
}

fn node_of(stat: &Stat) -> Node {
    Node {
        uid: stat.st_uid,
        mode: stat.st_mode & 0o7777,
        kind: FileType::from_raw_mode(stat.st_mode),
    }
}

/// A filesystem whose contents do not survive a reboot. Network filesystems
/// stay eligible, as in the released rule.
fn volatile_filesystem(kind: u64) -> bool {
    VOLATILE_FILESYSTEMS.contains(&kind)
}

/// Whether any prefix of `path` lies in a tree whose contents do not
/// survive a reboot. Containment is by components.
fn volatile_path(path: &Path) -> bool {
    VOLATILE_ROOTS
        .iter()
        .any(|root| contains(Path::new(root), path))
}

/// Whether `path` is spelt the way the OS resolves it — the released
/// `registryAbsolutePath(value) === value`, made structural over the raw
/// bytes. `path.resolve` leaves a path unchanged exactly when it is ONE
/// leading `/` and then non-empty components separated by ONE `/` each,
/// with no `.` or `..` among them; every other spelling (`/a/b/`, `/a//b`,
/// `/a/./b`, `/a/../b`, a relative path) is RESOLVED to another string and
/// so, by the released rule, refused rather than normalised.
///
/// Judged on the bytes, NOT on `Path::components`: that iterator drops a
/// trailing separator and collapses repeated ones, which would let
/// `/a/b/` through as though it were `/a/b`. The released registry also
/// bounds each component at 255 bytes, the whole at 4096, and refuses NUL,
/// a backslash and non-UTF-8 text; those are kept, so the range of legal
/// spellings this admits is exactly the released one and nothing wider.
fn canonical(path: &Path) -> bool {
    let bytes = path.as_os_str().as_encoded_bytes();
    if !bytes.starts_with(b"/")
        || bytes.len() >= MAX_PATH_BYTES
        || bytes.ends_with(b"/")
        || bytes.contains(&0)
        || bytes.contains(&b'\\')
        // Must be text: the released `registryPathText` refuses non-UTF-8.
        || std::str::from_utf8(bytes).is_err()
    {
        return false;
    }
    // Every component between the separators: non-empty, not `.` or `..`,
    // at most 255 bytes, and no control character or U+FFFD.
    bytes[1..].split(|byte| *byte == b'/').all(|component| {
        !component.is_empty()
            && component != b"."
            && component != b".."
            && component.len() <= MAX_NAME_BYTES
            && std::str::from_utf8(component).is_ok_and(|text| {
                !text.chars().any(|character| {
                    character < ' ' || character == '\u{7f}' || character == '\u{FFFD}'
                })
            })
    })
}

/// `lstat` without following: the node itself. `None` when absent; any
/// other failure is refused as untrusted.
fn lstat(path: &Path) -> Result<Option<Node>, Refused> {
    match statat(rustix::fs::CWD, path, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some(node_of(&stat))),
        Err(rustix::io::Errno::NOENT) => Ok(None),
        Err(_) => Err(Refused::Untrusted),
    }
}

/// The verified unit directory, opened once and held: every unit file and
/// every enablement link is then looked at THROUGH this descriptor, so a
/// path renamed afterwards changes nothing about the directory this handle
/// already holds.
struct Registry {
    /// The unit directory, verified and opened read-only, never through a link.
    directory: rustix::fd::OwnedFd,
    /// The path the walk proved physical. Kept beside the descriptor for
    /// the one place a LINK must be resolved by path (`realpath`), which
    /// has no descriptor-relative form.
    path: PathBuf,
}

impl Registry {
    /// Verify `directory` against the released `assertPersistentRegistryDirectory`
    /// and open it read-only.
    ///
    /// The walk is the released `inspectSystemdRegistryPath` on its ACCOUNT
    /// branch (`accountSystemdRegistryProgram`, the one `installedCore` —
    /// and so the released management program — is built from): from the
    /// root, every component a directory owned by this account or by root,
    /// never through a symbolic link, never under `/proc`, and no component
    /// in a volatile tree. SHARED ANCESTORS are allowed: trust is about who
    /// may create or replace the NEXT component, and ownership decides that
    /// at each step. The LEAF is where it stops: this account's own, and
    /// writable by no one else. The filesystem it lies on must be one whose
    /// contents survive a reboot, and the logical path must resolve to
    /// exactly where the walk ended.
    fn open(account: &impl Account, directory: &Path) -> Result<Self, Refused> {
        if !canonical(directory) {
            return Err(Refused::Untrusted);
        }
        let uid = account.euid();
        let root = lstat(Path::new("/"))?.ok_or(Refused::Untrusted)?;
        if root.kind != FileType::Directory || root.uid != 0 {
            return Err(Refused::Untrusted);
        }
        // Component by component from the root, each with a NOFOLLOW stat
        // so a link is seen as a link and refused.
        let parts: Vec<_> = directory.components().collect();
        let (leaf, ancestors) = parts.split_last().ok_or(Refused::Untrusted)?;
        let Component::Normal(leaf_name) = leaf else {
            return Err(Refused::Untrusted);
        };
        let mut walked = PathBuf::from("/");
        for part in ancestors.iter().skip(1) {
            let Component::Normal(name) = part else {
                return Err(Refused::Untrusted);
            };
            walked.push(name);
            // procfs magic links resolve in the caller's context, which
            // need not be the user manager's.
            if volatile_path(&walked) || contains(Path::new("/proc"), &walked) {
                return Err(Refused::Untrusted);
            }
            let node = lstat(&walked)?.ok_or(Refused::Untrusted)?;
            // An ancestor: a directory owned by this account or by root.
            // It MAY be shared — the released account branch.
            if node.kind != FileType::Directory || !node.trusted(uid) {
                return Err(Refused::Untrusted);
            }
        }
        walked.push(leaf_name);
        if volatile_path(&walked) || contains(Path::new("/proc"), &walked) {
            return Err(Refused::Untrusted);
        }
        let node = lstat(&walked)?.ok_or(Refused::Untrusted)?;
        // The leaf: this account's own directory, writable by no one else.
        if node.kind != FileType::Directory || node.uid != uid || node.shared() {
            return Err(Refused::Untrusted);
        }
        // The filesystem it lies on is not volatile. (`registryFilesystemIsVolatile`
        // is asked of the leaf in `assertPersistentRegistryDirectory`'s caller's
        // own tree; the leaf IS the directory whose contents must survive.)
        if volatile_filesystem(
            account
                .filesystem(&walked)
                .map_err(|_| Refused::Untrusted)?,
        ) {
            return Err(Refused::Untrusted);
        }
        // Opened read-only, a directory, never through a link, and then
        // verified ON THE DESCRIPTOR: whoever renames the path afterwards
        // changes nothing about the directory this handle holds.
        let handle = openat(
            rustix::fs::CWD,
            &walked,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|_| Refused::Untrusted)?;
        let opened = node_of(&fstat(&handle).map_err(|_| Refused::Untrusted)?);
        if opened.kind != FileType::Directory || opened.uid != uid || opened.shared() {
            return Err(Refused::Untrusted);
        }
        // The logical path must resolve to exactly where the walk ended.
        // No component was a link, so this is the same path; it is still
        // asked, so a link swapped in during the walk is caught.
        if std::fs::canonicalize(&walked).map_err(|_| Refused::Untrusted)? != walked {
            return Err(Refused::Untrusted);
        }
        Ok(Self {
            directory: handle,
            path: walked,
        })
    }

    /// The unit file facts of `name`: whether it exists, and, when it
    /// does, whether it is an ordinary owner-private file holding exactly
    /// `source`. The released `stat(file)` / `readPrivate(file) !== source`.
    ///
    /// A file that exists but cannot be read under the released rule (a
    /// link, a mode that lets the group at it, a directory, over the bound)
    /// is `exists: true, matches_source: false`: the released `stat` sees
    /// the entry and `readPrivate` throws, which the released `exactUnit`
    /// does not catch — and `unit_facts` refuses it as a mismatch.
    fn unit_file(&self, name: &str, source: &[u8]) -> Result<(bool, bool), Refused> {
        let path = Path::new(name);
        match lstat_at(&self.directory, path)? {
            Some(_) => Ok((
                true,
                released_private_file_at(&self.directory, path, MAX_UNIT_BYTES)
                    .is_ok_and(|bytes| bytes == source),
            )),
            None => Ok((false, false)),
        }
    }

    /// The released `verifiedEnablementLink(target, name)`: whether the
    /// `*.wants` link exists, is owned by this account and resolves to the
    /// unit file.
    ///
    /// * The `*.wants` directory is held to the released
    ///   `assertPersistentRegistryDirectory`: a link, a file, or a shared
    ///   directory standing where it must be is untrusted (52). Its
    ///   ABSENCE is not a failure — the released check runs before
    ///   creation — and means `false`: there is no link.
    /// * No entry at the link's path: `false`.
    /// * An entry that is not a symbolic link, or is owned by another
    ///   account: 55. A link that does not resolve to the unit file: 55.
    fn enablement_link(
        &self,
        target: Target,
        name: &str,
        account: &impl Account,
    ) -> Result<bool, Refused> {
        let wants = Path::new(target.wants_directory());
        match lstat_at(&self.directory, wants)? {
            Some(node) => {
                let uid = account.euid();
                if node.kind != FileType::Directory || node.uid != uid || node.shared() {
                    return Err(Refused::Untrusted);
                }
            }
            // Absent: no link to verify. The released `assertPersistentRegistryDirectory`
            // accepts a missing directory, and `stat(link)` then finds nothing.
            None => return Ok(false),
        }
        // The link itself, never followed.
        let link = wants.join(name);
        let Some(node) = lstat_at(&self.directory, &link)? else {
            return Ok(false);
        };
        if node.kind != FileType::Symlink || node.uid != account.euid() {
            return Err(Refused::Unit(UnitRefused::Enablement));
        }
        // `realpathSync.native(file) !== path.join(unitDir, name)`. The link
        // is resolved from the directory's own path, which the walk proved
        // physical; a link that cannot be resolved (dangling, looping) is 55.
        let expected = self.path.join(name);
        match std::fs::canonicalize(self.path.join(wants).join(name)) {
            Ok(real) if real == expected => Ok(true),
            _ => Err(Refused::Unit(UnitRefused::Enablement)),
        }
    }
}

/// `lstat` relative to an open directory, without following: the node
/// itself. `None` when absent; a lookup that fails for any other reason
/// (a denied lookup, a lost component) is refused as untrusted rather than
/// read as either presence or absence.
fn lstat_at(directory: &impl rustix::fd::AsFd, path: &Path) -> Result<Option<Node>, Refused> {
    match statat(directory, path, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some(node_of(&stat))),
        Err(rustix::io::Errno::NOENT) => Ok(None),
        Err(_) => Err(Refused::Untrusted),
    }
}

#[cfg(test)]
mod tests;
