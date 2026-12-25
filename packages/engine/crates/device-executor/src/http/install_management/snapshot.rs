//! The file backup and rollback of an upgrade transaction, taken alone.
//!
//! The released upgrade (`switchUpgrade` in the Node management program,
//! `ssh-device-persistent-runtime.ts`) saves every file it is about to
//! replace BEFORE it stops a single unit, replaces them one by one, and — if
//! anything goes wrong — puts the saved bytes back. This module is that
//! save → replace → restore slice for a host with no Node. It stops nothing,
//! starts nothing, reloads nothing and decides nothing: it moves bytes
//! between named files under named directories, and nothing else. Whether a
//! unit is to be stopped first, or which files a switch replaces, belongs to
//! the transaction that calls this.
//!
//! # What is kept, rule for rule
//!
//! * **Present or absent.** A file is read as the released `stat` +
//!   `readPrivate` read it: `lstat` says whether a name exists (`ENOENT` and
//!   `ENOTDIR` are "absent", every other error is an error), and a name that
//!   exists must be an ordinary file of this account, mode exactly `0600`,
//!   within the bound — read on the descriptor that was opened
//!   (`super::super::credentials::released_private_file_at`, the released
//!   reader itself). A name that is absent is remembered as absent; no
//!   placeholder is written for it, as the released backup wrote none.
//! * **The backup.** A NEW directory under a trusted directory the caller
//!   names — the released program creates `.upgrade-XXXXXX` under its base,
//!   beside the state directory, not inside it — mode `0700`, holding each
//!   saved file's bytes as `files/<name>`, mode `0600`. It is the one
//!   durable record of what the host looked like before.
//! * **Publication is atomic.** A replacement is written to a staged name
//!   in the SAME directory as its target, mode `0600`, synced, then renamed
//!   over the target: a reader of the target sees the old bytes or the new
//!   ones, never a half-written file. A removal is one `unlinkat`.
//! * **Only our own publications are undone.** Rollback compares every
//!   target with the bytes THIS backup last published there. A target that
//!   no longer holds them was changed by someone else after the switch —
//!   a renewal that rewrote the leaf, an operator, another transaction — and
//!   is NOT overwritten. That refusal is the released rule, and it is what
//!   keeps a rollback from destroying a change it did not make.
//! * **A failed rollback keeps the backup.** The released transaction fails
//!   `54` and leaves its `.upgrade-*` directory for a human. So does this
//!   one: [`Backup::discard`] is the only way a backup is removed, and a
//!   caller that could not restore must not call it.
//!
//! # Every operation is relative to a verified directory
//!
//! The caller hands over an OPEN directory (`OwnedFd`), not a path.
//! [`directory`] checks it on its descriptor — a directory, of this
//! account's effective uid, mode exactly what the caller names — and hands
//! back a [`Directory`] that every later open, stat, create, rename and
//! unlink is relative to. Whoever renames or replaces the path afterwards
//! changes nothing about the directory this handle already holds; a symbolic
//! link standing where a file must be is refused by `NOFOLLOW` on the open,
//! never followed.
//!
//! # Nothing is logged, ever
//!
//! Saved bytes are `identity.json` (which holds the bearer), `ca.key` and
//! `tls.pem`. No type here is `Debug` over saved bytes; no error, outcome or
//! record carries a byte of them. The most a caller can learn about a file
//! is its length and its SHA-256, which is what a human compares a kept
//! backup against. Errors are fixed words naming no path.
//!
//! # Calling it twice
//!
//! [`Backup::take`] always creates a NEW backup directory; two backups of
//! the same files never share one. [`Backup::apply`] may be called more than
//! once (the released transaction publishes in rounds — the leaf and its
//! marker are saved and published after the units are stopped): each call
//! records what it published, and each target remembers only its ORIGINAL
//! bytes from `take`, which is what rollback restores. A target published
//! twice is rolled back once, to the original. Rollback and discard each
//! settle the backup exactly once; a second call refuses.

use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::{OsStr, OsString},
    fs::File,
    io::{self, Write},
    os::unix::ffi::{OsStrExt, OsStringExt},
    path::Path,
};

use rustix::{
    fd::OwnedFd,
    fs::{
        AtFlags, FileType, Mode, OFlags, Stat, fstat, fsync, mkdirat, openat, renameat, statat,
        unlinkat,
    },
    io::Errno,
    process::geteuid,
};
#[cfg(test)]
use sha2::{Digest, Sha256};

use super::super::credentials::released_private_file_at;

#[cfg(test)]
mod tests;

/// The bound the released reader holds every private file to.
const LIMIT: u64 = 64 * 1024;
/// The mode the released installer writes every private file with.
const PRIVATE: Mode = Mode::from_raw_mode(0o600);
/// The mode of every directory the released program creates for itself.
const OWN_DIRECTORY: Mode = Mode::from_raw_mode(0o700);
/// The prefix the released upgrade gives its backup directories.
const BACKUP_PREFIX: &str = ".upgrade-";

/// The name under which a backup keeps its saved files.
fn files_name() -> &'static OsStr {
    OsStr::new("files")
}

/// The name the released upgrade gives the record it keeps in its backup
/// directory: what a LATER transaction reads to decide whether a residue
/// belongs to its own device or endpoint.
fn restore_name() -> &'static OsStr {
    OsStr::new("restore.json")
}

/// What the released upgrade writes to `restore.json`, in its shape and
/// its order, so that a backup this slice leaves behind is one the released
/// residue rule reads without knowing who wrote it.
///
/// The fields are the transaction's, already checked: this slice serializes
/// what it is given and validates nothing here. Three of them are what the
/// released rule reads back — `deviceId`, `endpointHost`, `port` — and the
/// rest are kept for a human, as the released program kept them and never
/// read them. `serde` emits them in declaration order, compact, which is
/// Node's `JSON.stringify` byte for byte.
///
/// Not `Debug`: the device id and endpoint name an installation.
#[derive(Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RestoreRecord {
    /// The installation's device id, as the record reader checked it.
    pub(crate) device_id: String,
    /// The endpoint host the installation answers on.
    pub(crate) endpoint_host: String,
    /// Its port.
    pub(crate) port: i64,
    /// The artifact digest the installation ran BEFORE the switch.
    pub(crate) previous_digest: String,
    /// The digest it is switching TO.
    pub(crate) artifact_digest: String,
    /// Every managed unit's state before the switch, in the released
    /// `[name, state]` pairs and order.
    pub(crate) units: Vec<(String, UnitState)>,
}

/// One managed unit's state as the released `exactUnit` reports it, with the
/// same member names in the same order. Every member is the transaction's
/// finding; none is derived here.
#[derive(Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UnitState {
    pub(crate) exists: bool,
    pub(crate) loaded: bool,
    pub(crate) needs_reload: bool,
    pub(crate) enabled: bool,
    pub(crate) active: bool,
    pub(crate) failed: bool,
    pub(crate) transitioning: bool,
    pub(crate) external_stops: bool,
}

/// Every way this slice refuses, as fixed words the caller maps to the
/// released statuses: `46` is a file that is not what the rules require or
/// that was changed by someone else, `54` an unfinished upgrade whose backup
/// was kept. No variant carries data, so the type can safely be `Debug`:
/// printing it can never print a path, a host or a byte of a saved file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// A file, directory or name is not what the released rules require:
    /// absent where it must exist, a link, the wrong mode or owner, past the
    /// bound, or — on rollback — changed by someone other than this backup.
    Mismatch,
    /// The backup could not be created, written, read back, published or
    /// removed. Whatever was kept stays kept; nothing here says what.
    Unavailable,
}

/// The released `stat`: a missing name is `undefined`, every other error is
/// thrown. The two errors that mean "absent" are told apart from the rest
/// once, here.
fn absent(error: &io::Error) -> bool {
    if error.kind() == io::ErrorKind::NotFound {
        return true;
    }
    error
        .raw_os_error()
        .is_some_and(|value| Errno::from_raw_os_error(value) == Errno::NOTDIR)
}

/// A failure of a name that exists. The released `readPrivate` fails `46`
/// for every way a file is not what the rules say — a link standing there
/// (`ELOOP`, which is what `O_NOFOLLOW` answers a link with on Linux), not
/// an ordinary file, a directory (`EISDIR`), the wrong owner or mode
/// (`EACCES`), past the bound (`InvalidData`, the released reader's own
/// refusal) — and all of those are a mismatch here. Every other failure is
/// the host's, not the file's: unavailable.
fn refused(error: &io::Error) -> Refused {
    if matches!(
        error.kind(),
        io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidData
    ) {
        return Refused::Mismatch;
    }
    if error.raw_os_error().is_some_and(|value| {
        matches!(
            Errno::from_raw_os_error(value),
            Errno::LOOP | Errno::ACCESS | Errno::PERM | Errno::NOTDIR | Errno::ISDIR
        )
    }) {
        Refused::Mismatch
    } else {
        Refused::Unavailable
    }
}

/// A system call's failure as the `std::io` error the helpers above read.
fn failed(error: Errno) -> io::Error {
    error.into()
}

/// Does `name` exist under `directory`, without following a link?
fn present_at(directory: impl rustix::fd::AsFd, name: &OsStr) -> io::Result<bool> {
    match statat(directory, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(_) => Ok(true),
        Err(error) if absent(&failed(error)) => Ok(false),
        Err(error) => Err(failed(error)),
    }
}

/// The facts of a directory this account owns with mode exactly `mode`, or
/// `None`. Checked on the descriptor given, never on a path.
fn own_directory(facts: &Stat, mode: Mode) -> bool {
    FileType::from_raw_mode(facts.st_mode) == FileType::Directory
        && facts.st_uid == geteuid().as_raw()
        && facts.st_mode & 0o777 == mode.bits()
}

/// Open `name` under `parent` as this account's own `0700` directory, or
/// refuse. Readable (it is listed and synced), and `NOFOLLOW`: a link
/// standing where the directory must be is refused, never followed.
fn open_own_directory_at(parent: impl rustix::fd::AsFd, name: &OsStr) -> io::Result<OwnedFd> {
    let child = openat(parent, name, READABLE_DIRECTORY, Mode::empty()).map_err(failed)?;
    let facts = fstat(&child).map_err(failed)?;
    if !own_directory(&facts, OWN_DIRECTORY) {
        return Err(io::Error::from(io::ErrorKind::PermissionDenied));
    }
    Ok(child)
}

/// Write `bytes` to a NEW file `name` under `directory`, mode `0600`, and
/// sync it — the released `writePrivate` (`wx`, `0600`), made durable. A
/// name that already exists is refused, never overwritten.
fn write_private_at(
    directory: impl rustix::fd::AsFd,
    name: &OsStr,
    bytes: &[u8],
) -> io::Result<()> {
    let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut file = File::from(openat(directory, name, flags, PRIVATE).map_err(failed)?);
    file.write_all(bytes)?;
    file.sync_all()
}

/// Six characters of the released backup alphabet, from the crate's random
/// source. `None` when no randomness is available.
fn six() -> Option<String> {
    const ALPHABET: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut random = [0u8; 6];
    getrandom::fill(&mut random).ok()?;
    Some(
        random
            .iter()
            .map(|byte| ALPHABET[*byte as usize % ALPHABET.len()] as char)
            .collect(),
    )
}

/// A digest a human compares a kept backup with. Read by [`Backup::report`],
/// which the tests use to check a kept backup's own bookkeeping; no shipped
/// code path reports a backup (a recovery leaves it for a human to inspect by
/// hand with `sha256sum`).
#[cfg(test)]
fn sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// An open directory, checked on its descriptor and readable through it.
///
/// Not `Debug`. Created only by [`directory`], the one place a directory's
/// facts are decided.
pub(crate) struct Directory {
    directory: OwnedFd,
}

/// Hold the directory `owned` names and check it ON ITS DESCRIPTOR: a
/// directory, owned by this account's effective uid, mode exactly `mode`.
///
/// The descriptor handed in may be an `O_PATH` one — that is how the record
/// reader holds a state directory, and it is enough for every `openat`. This
/// slice needs two things more, `fsync` and a directory listing, which an
/// `O_PATH` descriptor refuses (`EBADF`). So the directory is opened AGAIN
/// through the descriptor given — `openat(owned, ".")`, no path involved —
/// and it is THAT descriptor, of the same inode, that is verified and kept.
/// The check lands on the descriptor this slice will actually use, so a
/// directory that is not readable is refused here rather than failing
/// half-way through a backup.
///
/// The caller names the mode because the released program holds directories
/// to more than one rule (`0700` for a state directory and for its base; a
/// unit directory to "not group- or world-writable"), and which rule applies
/// is the transaction's knowledge, not this slice's.
pub(crate) fn directory(owned: OwnedFd, mode: Mode) -> Result<Directory, Refused> {
    // First, what the caller handed over must be a directory of this
    // account's with the mode named — a plain file is a mismatch, decided
    // before anything is opened through it.
    let given = fstat(&owned).map_err(|_| Refused::Unavailable)?;
    if FileType::from_raw_mode(given.st_mode) != FileType::Directory {
        return Err(Refused::Mismatch);
    }
    let readable =
        openat(&owned, ".", READABLE_DIRECTORY, Mode::empty()).map_err(|_| Refused::Unavailable)?;
    // Then the descriptor that is KEPT is held to the same rules, so the
    // check is on what this slice will use, not on what the caller had.
    let facts = fstat(&readable).map_err(|_| Refused::Unavailable)?;
    if !own_directory(&facts, mode) {
        return Err(Refused::Mismatch);
    }
    Ok(Directory {
        directory: readable,
    })
}

/// How every directory this slice keeps is opened: read only, so it can be
/// listed and synced; never following a link; closed on exec.
const READABLE_DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

impl Directory {
    /// The descriptor, for a caller that opens its own files through the
    /// directory that was verified here. Borrowed, so the directory stays
    /// open and verified for as long as this value does.
    pub(crate) fn as_fd(&self) -> impl rustix::fd::AsFd {
        &self.directory
    }
}

/// One named file under one open directory.
///
/// Not `Debug`: its name alone is harmless, but a derived implementation on
/// a type that sits next to saved bytes invites one that prints them.
pub(crate) struct Target {
    directory: OwnedFd,
    name: OsString,
}

impl Target {
    /// Name a file under a directory the caller had verified. `None` for a
    /// name that is not one plain component: empty, holding a separator or
    /// a NUL, or `.`/`..`. The directory is not checked here — the caller
    /// verified it once with [`directory`] and builds its targets from the
    /// `Directory` that returned.
    pub(crate) fn new(directory: &Directory, name: impl Into<OsString>) -> Option<Self> {
        let name = name.into();
        let bytes = name.as_bytes();
        let plain = !bytes.is_empty()
            && !bytes.contains(&b'/')
            && !bytes.contains(&0)
            && !matches!(bytes, b"." | b"..");
        if !plain {
            return None;
        }
        // A duplicate of the verified descriptor: the target keeps the
        // directory open for as long as it lives, whichever outlives.
        Some(Self {
            directory: directory.directory.try_clone().ok()?,
            name,
        })
    }

    /// The target's current bytes, or `None` when it is absent, held to the
    /// released reader's rules on the descriptor that is read.
    fn read(&self) -> Result<Option<Vec<u8>>, Refused> {
        match present_at(&self.directory, &self.name) {
            Ok(true) => (),
            Ok(false) => return Ok(None),
            Err(error) => return Err(refused(&error)),
        }
        released_private_file_at(&self.directory, Path::new(&self.name), LIMIT)
            .map(Some)
            .map_err(|error| refused(&error))
    }

    /// Replace the target with `bytes`, atomically: a staged file beside it
    /// in the same directory under a fresh name, written, synced, then
    /// renamed over the target. The staged name is new every time — the
    /// released `replaceUpgradeFile` uses a fresh `mkdtemp` per call — so a
    /// stage left by a crashed round is never reopened and a shorter
    /// replacement can never leave a longer one's tail behind it.
    fn publish(&self, bytes: &[u8]) -> io::Result<()> {
        // A staged name is drawn fresh and created exclusively, so it can
        // never be a stage anyone else made. A collision with a name that
        // already exists is not a failure of the publication: draw again,
        // as the released `mkdtemp` does, a bounded number of times.
        for _ in 0..8 {
            let stage = OsString::from(format!(".anywhere-upgrade-{}", six().ok_or_else(not_found)?));
            match self.publish_through(&stage, bytes) {
                Err(error) if error.raw_os_error() == Some(Errno::EXIST.raw_os_error()) => {
                    continue;
                }
                outcome => return outcome,
            }
        }
        Err(not_found())
    }

    /// One attempt of [`Target::publish`]: write `bytes` to the fresh
    /// `stage`, sync it, rename it over the target. A stage this attempt
    /// created is removed if the rename fails, so it is never left behind.
    fn publish_through(&self, stage: &OsStr, bytes: &[u8]) -> io::Result<()> {
        let flags =
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut staged =
            File::from(openat(&self.directory, stage, flags, PRIVATE).map_err(failed)?);
        staged.write_all(bytes)?;
        staged.sync_all()?;
        drop(staged);
        match renameat(&self.directory, stage, &self.directory, &self.name) {
            Ok(()) => Ok(()),
            Err(error) => {
                // The stage is this attempt's own; a rename that failed
                // leaves it to be removed here, never to be left behind.
                let _ = unlinkat(&self.directory, stage, AtFlags::empty());
                Err(failed(error))
            }
        }
    }

    /// Remove the target. One `unlinkat`; a link standing there is removed
    /// as a link and never followed.
    fn remove(&self) -> io::Result<()> {
        unlinkat(&self.directory, &self.name, AtFlags::empty()).map_err(failed)
    }
}

/// What a rollback did, in fixed words. Never a byte, never a path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Restored {
    /// Every target holds its original bytes again — or is absent again, for
    /// a target that was absent when the backup was taken.
    Original,
    /// A target no longer held what this backup published to it, so every
    /// target was left exactly as found and the backup is kept. The refusal
    /// is decided BEFORE the first target is touched.
    ChangedByAnother,
}

/// One file of a backup, as a human compares it: the name, how many bytes
/// were saved and their SHA-256. No bytes, no content, ever.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    name: OsString,
    saved: Option<usize>,
    digest: Option<String>,
}

#[cfg(test)]
impl Entry {
    /// The file's own name.
    pub(crate) fn name(&self) -> &OsStr {
        &self.name
    }

    /// How many bytes were saved, or `None` when the file was absent when
    /// the backup was taken.
    pub(crate) fn saved_len(&self) -> Option<usize> {
        self.saved
    }

    /// The SHA-256 of the SAVED bytes as lower-case hex, or `None` when the
    /// file was absent. A human runs `sha256sum` on the kept backup's
    /// `files/<name>` and compares, to establish that the backup is intact.
    pub(crate) fn saved_sha256(&self) -> Option<&str> {
        self.digest.as_deref()
    }
}

/// A kept backup as a human reads it: where it is and one entry per target.
/// No bytes, no content, ever.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Report {
    /// The backup directory's own name under the trusted directory.
    pub(crate) location: OsString,
    /// One entry per target, in name order.
    pub(crate) entries: Vec<Entry>,
}

/// What one target was when the backup was taken, and what this backup last
/// published to it. Never `Debug`: both hold the bearer's neighbours.
struct Record {
    target: Target,
    /// The bytes the file held, or `None` when it was absent.
    saved: Option<Vec<u8>>,
    /// What this backup last published: `None` when it published nothing
    /// there; `Some(bytes)` a replacement; `Some(None)` a removal.
    published: Option<Option<Vec<u8>>>,
}

/// A backup: every target's original bytes, kept on disk under a trusted
/// directory, and the record of what was published where.
///
/// Not `Debug`. It holds the bearer's neighbours.
pub(crate) struct Backup {
    home: Directory,
    location: OsString,
    files: BTreeMap<OsString, Record>,
    /// The exact bytes of the `restore.json` this backup wrote, or `None`
    /// when it was asked to write none. Kept so that `discard` removes the
    /// file only while it still holds THESE bytes.
    restore: Option<Vec<u8>>,
    /// Set once rollback or discard has settled this backup.
    settled: bool,
}

impl Backup {
    /// Save every target's present bytes to a NEW backup directory under
    /// `home`, with no `restore.json`.
    ///
    /// The same as [`Backup::take_with_record`] with no record: for a
    /// backup that is not an upgrade's, or whose transaction keeps its own.
    /// Every shipped caller is an upgrade and passes a record; this form is
    /// the tests' way to make a bare backup.
    #[cfg(test)]
    pub(crate) fn take(
        home: Directory,
        targets: impl IntoIterator<Item = Target>,
    ) -> Result<Self, Refused> {
        Self::take_with_record(home, targets, None)
    }

    /// Save every target's present bytes to a NEW backup directory under
    /// `home`, and write `record` beside them as `restore.json`.
    ///
    /// Nothing is published and no target is changed. A target that is
    /// absent is remembered as absent and gets no file in the backup, as the
    /// released backup wrote none; one that exists must pass the released
    /// reader's rules, or the whole backup is refused. Every target is read
    /// BEFORE anything is created, so a refused read leaves no directory
    /// behind; if the backup cannot be written afterwards, the directory it
    /// began is removed again.
    ///
    /// `restore.json` is written FIRST, before any saved file, exactly as
    /// the released transaction writes it: from the moment the directory
    /// exists it already says whose it is, so a crash in the middle of
    /// saving still leaves a residue a later transaction can attribute.
    /// Mode `0600`, the released `writePrivate` (`wx`), and read back to
    /// prove the bytes landed.
    pub(crate) fn take_with_record(
        home: Directory,
        targets: impl IntoIterator<Item = Target>,
        record: Option<&RestoreRecord>,
    ) -> Result<Self, Refused> {
        // Serialize before anything is created: a record that cannot be
        // serialized (it cannot happen with these types) refuses here.
        let restore = match record {
            Some(record) => Some(serde_json::to_vec(record).map_err(|_| Refused::Mismatch)?),
            None => None,
        };
        let mut files = BTreeMap::new();
        let mut names = BTreeSet::new();
        for target in targets {
            // One name, one backup file: two targets of one name would
            // share it and the second would overwrite the first.
            if !names.insert(target.name.clone()) {
                return Err(Refused::Mismatch);
            }
            let saved = target.read()?;
            files.insert(
                target.name.clone(),
                Record {
                    target,
                    saved,
                    published: None,
                },
            );
        }
        let location = create_backup_directory(&home).map_err(|error| refused(&error))?;
        // From here on a failure must leave nothing behind but what was
        // there before: the new directory is removed again, and only the
        // files this backup had managed to write are what it may remove.
        let written: BTreeSet<OsString> = files
            .iter()
            .filter(|(_, record)| record.saved.is_some())
            .map(|(name, _)| name.clone())
            .collect();
        let restore_written: Option<Vec<u8>> = restore
            .as_deref()
            .map(|bytes| write_restore(&home, &location, bytes))
            .transpose()
            .map_err(|error| {
                let _ = remove_backup_directory(&home, &location, &written, None);
                refused(&error)
            })?;
        match write_backup(&home, &location, &files) {
            Ok(()) => Ok(Self {
                home,
                location,
                files,
                restore: restore_written,
                settled: false,
            }),
            Err(error) => {
                let _ =
                    remove_backup_directory(&home, &location, &written, restore_written.as_deref());
                Err(refused(&error))
            }
        }
    }

    /// The report a human compares the kept backup with. Names no path
    /// beyond the backup's own name, and no byte of any saved file.
    #[cfg(test)]
    pub(crate) fn report(&self) -> Report {
        Report {
            location: self.location.clone(),
            entries: self
                .files
                .iter()
                .map(|(name, record)| Entry {
                    name: name.clone(),
                    saved: record.saved.as_ref().map(Vec::len),
                    digest: record.saved.as_deref().map(sha256),
                })
                .collect(),
        }
    }

    /// Add targets whose contents may still change until their writers are stopped.
    pub(crate) fn extend(&mut self, targets: impl IntoIterator<Item = Target>) -> Result<(), Refused> {
        self.unsettled()?;
        let mut added = BTreeMap::new();
        for target in targets {
            let name = target.name.clone();
            if self.files.contains_key(&name) || added.contains_key(&name) {
                return Err(Refused::Mismatch);
            }
            let saved = target.read()?;
            added.insert(name, Record { target, saved, published: None });
        }
        // Keep the known backup entries even if persistence fails partway.
        // Recovery must never take a partially written recovery record as success.
        let written = write_backup(&self.home, &self.location, &added);
        self.files.append(&mut added);
        written.map_err(|error| refused(&error))
    }

    /// Compare every target against its saved or last published value.
    /// This check does not change any file or settle the backup.
    pub(crate) fn verify_current(&self) -> Result<(), Refused> {
        self.verify_except(&[])
    }

    pub(crate) fn verify_except(&self, mutable: &[&str]) -> Result<(), Refused> {
        self.unsettled()?;
        for (name, record) in &self.files {
            if mutable.iter().any(|value| name == OsStr::new(value)) {
                continue;
            }
            let expected = record.published.as_ref().unwrap_or(&record.saved);
            if &record.target.read()? != expected {
                return Err(Refused::Mismatch);
            }
        }
        Ok(())
    }

    /// Publish to each named target, atomically, and record what was
    /// published where. `Some(bytes)` replaces the target; `None` removes
    /// it. Every name must be one of the backup's targets — a file that was
    /// never saved cannot be restored, so it is never published.
    ///
    /// Reject a stale batch before publishing any of it. Check each target
    /// again immediately before its publication. The caller holds the
    /// installation lock for the whole transaction. These checks detect
    /// drift from other writers, but do not make the comparison and rename
    /// atomic against writers that do not take the lock.
    ///
    /// Stops at the first failure. The caller decides whether to roll back.
    pub(crate) fn apply(
        &mut self,
        updates: impl IntoIterator<Item = (OsString, Option<Vec<u8>>)>,
    ) -> Result<(), Refused> {
        self.unsettled()?;
        let updates: Vec<_> = updates.into_iter().collect();
        let mut names = BTreeSet::new();
        for (name, _) in &updates {
            if !names.insert(name) {
                return Err(Refused::Mismatch);
            }
            let record = self.files.get(name).ok_or(Refused::Mismatch)?;
            let expected = record.published.as_ref().unwrap_or(&record.saved);
            if &record.target.read()? != expected {
                return Err(Refused::Mismatch);
            }
        }
        for (name, bytes) in updates {
            let record = self.files.get_mut(&name).ok_or(Refused::Mismatch)?;
            let expected = record.published.as_ref().unwrap_or(&record.saved);
            if &record.target.read()? != expected {
                return Err(Refused::Mismatch);
            }
            match &bytes {
                Some(bytes) => record
                    .target
                    .publish(bytes)
                    .map_err(|error| refused(&error))?,
                None => record.target.remove().map_err(|error| refused(&error))?,
            }
            record.published = Some(bytes);
        }
        Ok(())
    }

    /// Record one settled value written by a managed service, after the
    /// caller validates it and stops that service. Rollback still compares
    /// this exact value against the file before restoring anything.
    pub(crate) fn note_service_write(
        &mut self,
        name: &OsStr,
        bytes: Option<Vec<u8>>,
    ) -> Result<(), Refused> {
        self.unsettled()?;
        let record = self.files.get_mut(name).ok_or(Refused::Mismatch)?;
        if record.target.read()? != bytes {
            return Err(Refused::Mismatch);
        }
        record.published = Some(bytes);
        Ok(())
    }

    /// Put every target back to what it held when the backup was taken.
    ///
    /// A target that already holds its original bytes is left alone. One
    /// that does not must hold exactly what THIS backup last published to
    /// it; otherwise it was changed by someone else after the switch, and
    /// [`Restored::ChangedByAnother`] is returned with NOTHING touched and
    /// the backup kept. Every target is checked BEFORE the first is
    /// restored, so the decision is all or nothing.
    pub(crate) fn rollback(&mut self) -> Result<Restored, Refused> {
        self.unsettled()?;
        // What must be done, decided for every target first.
        let mut plan = Vec::new();
        for (name, record) in &self.files {
            let current = record.target.read()?;
            if current == record.saved {
                // Never published to, or already put back.
                continue;
            }
            match (&record.published, &current) {
                // Only our own publication is undone.
                (Some(published), current) if published == current => {}
                _ => {
                    // Left exactly as found. The backup is kept for a human,
                    // and this backup will not be asked again.
                    self.settled = true;
                    return Ok(Restored::ChangedByAnother);
                }
            }
            plan.push(name.clone());
        }
        for name in &plan {
            let record = &self.files[name];
            match &record.saved {
                Some(bytes) => record
                    .target
                    .publish(bytes)
                    .map_err(|error| refused(&error))?,
                // It was absent before: absent again.
                None => record.target.remove().map_err(|error| refused(&error))?,
            }
        }
        // Whether everything was put back or nothing was touched, this
        // backup has said all it has to say: a second rollback would either
        // repeat a restore or restate a refusal. The backup itself is kept
        // until the caller discards it.
        self.settled = true;
        Ok(Restored::Original)
    }

    /// Remove the backup directory. The ONLY way a backup is removed; a
    /// caller whose rollback did not restore everything must not call it.
    /// Consumes the backup: it cannot be rolled back after it is gone.
    ///
    /// Removes only what this backup wrote: the saved files by name, the
    /// `files/` directory, its own `restore.json` and the backup directory
    /// itself. Any other name under either — an operator's note, a file
    /// another process dropped in — is found BEFORE anything is removed,
    /// and the whole removal is refused with every byte left in place.
    ///
    /// The `restore.json` is removed only while it STILL holds the exact
    /// bytes this backup wrote to it. A human who annotated the record, or
    /// anything that rewrote it, has made it theirs: the discard refuses
    /// and the whole backup is kept.
    pub(crate) fn discard(self) -> Result<(), Refused> {
        let written: BTreeSet<OsString> = self
            .files
            .iter()
            .filter(|(_, record)| record.saved.is_some())
            .map(|(name, _)| name.clone())
            .collect();
        remove_backup_directory(
            &self.home,
            &self.location,
            &written,
            self.restore.as_deref(),
        )
        .map_err(|error| refused(&error))
    }

    fn unsettled(&self) -> Result<(), Refused> {
        if self.settled {
            Err(Refused::Mismatch)
        } else {
            Ok(())
        }
    }
}

/// Create `.upgrade-XXXXXX` under `home`, mode `0700`, then `files/` inside
/// it, both verified on their descriptors. Six characters of the released
/// alphabet; a name that already exists is retried with a fresh one, never
/// reused.
fn create_backup_directory(home: &Directory) -> io::Result<OsString> {
    for _ in 0..8 {
        let candidate = OsString::from(format!("{BACKUP_PREFIX}{}", six().ok_or_else(not_found)?));
        match mkdirat(&home.directory, &candidate, OWN_DIRECTORY) {
            Ok(()) => {
                // The directory exists and is ours. Whatever happens next,
                // a failure takes it away again: a half-made backup is not
                // a residue a later transaction should have to judge.
                if let Err(error) = create_files_directory(home, &candidate) {
                    // Just created by this call, and `files/` is empty in
                    // it: nothing of anyone else's can be there yet.
                    let _ = remove_backup_directory(home, &candidate, &BTreeSet::new(), None);
                    return Err(error);
                }
                return Ok(candidate);
            }
            // A name that exists is never reused: draw a fresh one.
            Err(Errno::EXIST) => continue,
            Err(error) => return Err(failed(error)),
        }
    }
    Err(not_found())
}

/// Create `files/` inside the new backup directory and verify it on its
/// descriptor.
fn create_files_directory(home: &Directory, location: &OsStr) -> io::Result<()> {
    let directory = open_own_directory_at(&home.directory, location)?;
    mkdirat(&directory, files_name(), OWN_DIRECTORY).map_err(failed)?;
    open_own_directory_at(&directory, files_name())?;
    Ok(())
}

fn not_found() -> io::Error {
    io::Error::from(io::ErrorKind::NotFound)
}

/// Write every saved file into the new backup directory, and read each one
/// back to prove the bytes landed: a backup is only a backup if it reads
/// back as what was saved.
fn write_backup(
    home: &Directory,
    location: &OsStr,
    files: &BTreeMap<OsString, Record>,
) -> io::Result<()> {
    let directory = open_own_directory_at(&home.directory, location)?;
    let files_directory = open_own_directory_at(&directory, files_name())?;
    for (name, record) in files {
        if let Some(bytes) = &record.saved {
            write_private_at(&files_directory, name, bytes)?;
            let back = released_private_file_at(&files_directory, Path::new(name), LIMIT)?;
            if back != *bytes {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
        }
    }
    // The directory entries themselves are durable too.
    fsync(&files_directory).map_err(failed)?;
    fsync(&directory).map_err(failed)?;
    fsync(&home.directory).map_err(failed)?;
    Ok(())
}

/// Remove a backup directory and everything in it: the named files under
/// `files/`, `files/`, the `restore.json` this backup wrote, the directory.
/// `written` is the exact set of names under `files/` the caller put there;
/// `restore` is the exact bytes of the `restore.json` it wrote, or `None`
/// when it wrote none. Any OTHER name under `files/`, any entry in the
/// backup directory besides `files/` and (when `restore` is `Some`) a
/// `restore.json` that still holds those bytes, is found BEFORE the first
/// removal and makes the whole removal refuse, so nothing of anyone else's
/// is ever deleted — not even partially.
fn remove_backup_directory(
    home: &Directory,
    location: &OsStr,
    written: &BTreeSet<OsString>,
    restore: Option<&[u8]>,
) -> io::Result<()> {
    let directory = open_own_directory_at(&home.directory, location)?;
    let files = match open_own_directory_at(&directory, files_name()) {
        Ok(files) => Some(files),
        Err(error) if absent(&error) => None,
        Err(error) => return Err(error),
    };
    // ---- Judge everything first; remove nothing yet. ----
    let mut under_files: Vec<OsString> = Vec::new();
    if let Some(files) = &files {
        let mut entries = rustix::fs::Dir::read_from(files)?;
        while let Some(entry) = entries.read() {
            let entry = entry?;
            let name = entry.file_name().to_bytes();
            if matches!(name, b"." | b"..") {
                continue;
            }
            let name = OsString::from_vec(name.to_vec());
            if !written.contains(&name) {
                // A name this backup did not write: refuse, touch nothing.
                return Err(io::Error::from(io::ErrorKind::PermissionDenied));
            }
            under_files.push(name);
        }
    }
    let mut restore_present = false;
    let mut entries = rustix::fs::Dir::read_from(&directory)?;
    while let Some(entry) = entries.read() {
        let entry = entry?;
        let name = entry.file_name().to_bytes();
        if matches!(name, b"." | b"..") {
            continue;
        }
        if name == files_name().as_bytes() {
            continue;
        }
        if name == restore_name().as_bytes() {
            restore_present = true;
            continue;
        }
        // Something beside `files/` and `restore.json`: not this slice's.
        return Err(io::Error::from(io::ErrorKind::PermissionDenied));
    }
    drop(entries);
    // A `restore.json` is this backup's only if it wrote one AND what is
    // there now is byte for byte what it wrote. Absent when it wrote none
    // (someone took it) is not ours to object to; present when it wrote
    // none, or changed, is someone else's.
    let mut remove_restore = false;
    if restore_present {
        match restore {
            Some(written_bytes) => {
                let found = released_private_file_at(&directory, Path::new(restore_name()), LIMIT)?;
                if found != written_bytes {
                    return Err(io::Error::from(io::ErrorKind::PermissionDenied));
                }
                remove_restore = true;
            }
            // This backup wrote no record; one that is there is not its own.
            None => return Err(io::Error::from(io::ErrorKind::PermissionDenied)),
        }
    }
    // ---- Everything is ours; now remove. ----
    if remove_restore {
        unlinkat(&directory, restore_name(), AtFlags::empty()).map_err(failed)?;
    }
    if let Some(files) = files {
        for name in &under_files {
            unlinkat(&files, name, AtFlags::empty()).map_err(failed)?;
        }
        unlinkat(&directory, files_name(), AtFlags::REMOVEDIR).map_err(failed)?;
    }
    unlinkat(&home.directory, location, AtFlags::REMOVEDIR).map_err(failed)?;
    fsync(&home.directory).map_err(failed)?;
    Ok(())
}

/// Write `bytes` as the backup's `restore.json`: a NEW file, mode `0600`,
/// synced, then read back to prove the bytes landed. Returns the bytes
/// written, for `discard` to hold.
fn write_restore(home: &Directory, location: &OsStr, bytes: &[u8]) -> io::Result<Vec<u8>> {
    let directory = open_own_directory_at(&home.directory, location)?;
    write_private_at(&directory, restore_name(), bytes)?;
    let back = released_private_file_at(&directory, Path::new(restore_name()), LIMIT)?;
    if back != bytes {
        return Err(io::Error::from(io::ErrorKind::InvalidData));
    }
    fsync(&directory).map_err(failed)?;
    Ok(bytes.to_vec())
}

/// Read a kept backup's `restore.json` through the directory descriptor,
/// bounded, for the transaction to parse strictly and judge by its own
/// rule.
///
/// The released residue rule reads exactly three members — `deviceId`,
/// `endpointHost`, `port` — and refuses `54` for a residue of the same
/// device, or of the same endpoint AND port. That judgement is the
/// transaction's; this returns the bytes it judges, under the released
/// reader's own rules on the descriptor: the backup directory must be this
/// account's `0700` and reached through `home` with no link followed, and
/// the record an ordinary `0600` file of this account within the bound.
/// `Ok(None)` when the backup holds no record at all.
///
/// Nothing is parsed here, so nothing of the record can reach an error: a
/// malformed record is the transaction's to refuse, not this slice's to
/// describe.
pub(crate) fn restore_record(
    home: &Directory,
    location: &OsStr,
) -> Result<Option<Vec<u8>>, Refused> {
    let directory =
        open_own_directory_at(&home.directory, location).map_err(|error| refused(&error))?;
    match released_private_file_at(&directory, Path::new(restore_name()), LIMIT) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if absent(&error) => Ok(None),
        Err(error) => Err(refused(&error)),
    }
}

/// The names of every backup residue under `home`: directories named with
/// the released `.upgrade-` prefix and six characters of its alphabet. For
/// a transaction to judge by its own rule — the released one refuses `54`
/// for a residue of the same device or endpoint, and never removes it.
pub(crate) fn residue(home: &Directory) -> io::Result<Vec<OsString>> {
    let mut found = Vec::new();
    let mut entries = rustix::fs::Dir::read_from(home.as_fd())?;
    while let Some(entry) = entries.read() {
        let entry = entry?;
        let name = entry.file_name().to_bytes();
        if released_backup_name(name) {
            found.push(OsString::from_vec(name.to_vec()));
        }
    }
    Ok(found)
}

fn released_backup_name(name: &[u8]) -> bool {
    name.len() == BACKUP_PREFIX.len() + 6
        && name.starts_with(BACKUP_PREFIX.as_bytes())
        && name[BACKUP_PREFIX.len()..]
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric())
}
