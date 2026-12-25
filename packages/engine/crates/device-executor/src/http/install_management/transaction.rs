//! The Linux HTTPS Rust in-place switch, as ONE transaction: the Rust form
//! of the released `switchUpgrade` (`ssh-device-persistent-runtime.ts`) and
//! its Rust sibling `switchUpgradeRust` (`ssh-device-rust-upgrade.ts`), for
//! a host that runs no Node.
//!
//! This is the ORCHESTRATION: it stops, publishes, reloads, starts,
//! confirms and recovers, and it owns nothing of its own. Every step is one
//! of the modules this crate already has and Ubuntu has already run:
//!
//! | Step | Module |
//! |---|---|
//! | unit state under the released rules | [`super::systemd_facts::placement::verify`] |
//! | every `systemctl` call, through the bounded runner | [`super::systemd_facts::show::Runner`] |
//! | save → publish → restore → discard | [`super::snapshot::Backup`] |
//! | the new instance proves itself against the disk leaf | [`upgrade_auth`] |
//!
//! # The order is the safety argument
//!
//! The released order, neither relaxed nor narrowed:
//!
//! 1. **The lock is held.** The caller hands over the account's (and, under
//!    a data root, the storage's) open directory; [`switch`] verifies each
//!    descriptor names the directory the trusted layout names and re-takes
//!    the exclusive flock on it. `48` when another transaction holds it,
//!    `52` when a descriptor is not the trusted directory.
//! 2. **No residue.** Every `.upgrade-XXXXXX` under the base is read through
//!    its `restore.json`; one of the same device, or of the same endpoint
//!    and port, is an unfinished upgrade: `54`, and nothing is touched.
//! 3. **The installation is what the caller said.** The record's device,
//!    endpoint and port equal the request's (`46` / `61`); the bearer's
//!    SHA-256 equals the caller's fingerprint in constant time (`62`); the
//!    CA's DER hashes to the caller's fingerprint (`61`); the record has
//!    exactly its eight members and is byte-for-byte what is on disk.
//! 4. **The units are settled.** Every unit file equals the caller's
//!    `previous_sources`, every unit is exactly the managed one, and none is
//!    transitioning — polled for the released six seconds, then `63`. Any
//!    external stop dependency is `55`.
//! 5. **Backup.** `restore.json` first, then every present file among
//!    `identity.json`, `ca.pem`, `ca.key`, `runtime-control.cjs` and the
//!    three unit files.
//! 6. **Stop** timer → renew → service, then every snapshotted file still
//!    holds its saved bytes (`46`). The leaf and its marker are saved only
//!    now, after the renewal jobs have stopped.
//! 7. **Publish** the unit sources that differ, and `identity.json` with the
//!    new artifact digest, each atomically; `daemon-reload` when anything
//!    was published.
//! 8. **Start** the service, then wait — the released twenty-five seconds —
//!    for an instance that is NOT the previous one, announces the caller's
//!    contract digest (`59` otherwise), and is `is-active`. Then it proves
//!    itself: the disk leaf, the bearer, `kind: "run"` (`60`).
//! 9. **Restore the timer and renew service** to their prior activity, and
//!    hold every unit to its prior `enabled` and its expected `active`.
//!
//! # Recovery is all-or-nothing and keeps the backup
//!
//! Once a stop was requested, ANY failure runs the released recovery: stop
//! the new units, put back only what THIS transaction published, start the
//! old units again and prove the old Runtime answers. The first recovery
//! step that fails makes the outcome `54`, and the backup directory is left
//! for a human — [`Backup::discard`] is the only way it is ever removed, and
//! it is never reached on that path. Before a stop was requested, a failure
//! discards the backup: nothing on the host has changed.
//!
//! # The one entrance is `upgrade`
//!
//! No `dispatch` of its own: `switch_cli::upgrade` (the `upgrade` management
//! subcommand) supplies the bounded request, the two rendered source sets and
//! the open lock; see [`Input`]. Nothing here speaks SSH, opens a socket to
//! anything but the listener's own loopback address, or reads a path the
//! caller did not name.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use rustix::fs::{AtFlags, FlockOperation, Mode, OFlags, fstat, openat, statat};
use subtle::ConstantTimeEq;

use super::{
    record::{self, IdentityRecord},
    snapshot::{Backup, Directory, Refused as BackupRefused, RestoreRecord, Restored, Target, UnitState},
    systemd_facts::{
        self, Facts, Role,
        placement::{Account, Host, Layout, Sources, Units},
        show::Runner,
    },
};
use crate::http::active_leaf::upgrade_auth;

/// 46: a record, unit or identity that does not match.
pub(crate) const MISMATCH: u8 = 46;
/// 48: another transaction holds the account's lock.
pub(crate) const IN_PROGRESS: u8 = 48;
/// 52: a directory the transaction must trust cannot be.
pub(crate) const UNSAFE: u8 = 52;
/// 54: recovery could not finish; the backup is kept.
pub(crate) const RECOVERY: u8 = 54;
/// 61: the installed address or CA differs from the saved settings.
pub(crate) const TARGET_MISMATCH: u8 = 61;
/// 62: the installed credential differs from the saved credential.
pub(crate) const TOKEN_MISMATCH: u8 = 62;
/// 63: the units are still changing state.
pub(crate) const BUSY: u8 = 63;

/// The released `settledUpgradeUnits` window.
const SETTLE_LIMIT: Duration = Duration::from_secs(6);
/// The released `waitForUpgradeRuntime` window.
const RUNTIME_LIMIT: Duration = Duration::from_secs(25);
/// The released poll interval.
const POLL: Duration = Duration::from_millis(200);
/// The released `system()` timeout on one tool call.
const TOOL_LIMIT: Duration = Duration::from_secs(33);
/// The released `system()` bound on a reply.
const MAX_REPLY: u64 = 64 * 1024;
/// The state files the transaction snapshots before it stops anything.
const STATE_FILES: [&str; 7] = [
    "identity.json",
    "ca.pem",
    "ca.key",
    "runtime-control.cjs",
    "renew.sh",
    "run-profile.json",
    "credential.sha256",
];
/// The leaf and its marker, saved only after the renewal jobs have stopped.
const LEAF_FILES: [&str; 2] = ["tls.pem", "running-leaf"];

/// Every way the transaction refuses, as the released status the caller
/// already maps. No variant carries data: a caller learns why, never what
/// was found where.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// 46: a record, unit, file or identity that is not what the rules
    /// require, or that was changed by someone else.
    Mismatch,
    /// 48: the exclusive lock is held elsewhere.
    InProgress,
    /// 52: a directory that must be trusted is not.
    Unsafe,
    /// 54: recovery did not finish. The backup is kept.
    Recovery,
    /// 43 / 46 / 52 / 55: a unit is not as it must be, or the manager did
    /// not answer.
    Unit(systemd_facts::placement::Refused),
    /// 61: the record's endpoint is not the caller's.
    Target,
    /// 62: the bearer is not the caller's.
    Token,
    /// 63: a unit is still transitioning.
    Busy,
    /// 44: the manager refused a stop, reload or start, or the new service
    /// failed to come up.
    Stopped,
    /// 59: the new Runtime carries another contract.
    Contract,
    /// 60: the new Runtime did not prove itself.
    Unproven,
    /// 64: the previously active Runtime's identity could not be confirmed.
    PreviousUnverified,
}

impl Refused {
    /// The released status a caller already maps.
    pub(crate) fn status(self) -> u8 {
        match self {
            Self::Mismatch => MISMATCH,
            Self::InProgress => IN_PROGRESS,
            Self::Unsafe => UNSAFE,
            Self::Recovery => RECOVERY,
            Self::Unit(refused) => refused.status(),
            Self::Target => TARGET_MISMATCH,
            Self::Token => TOKEN_MISMATCH,
            Self::Busy => BUSY,
            Self::Stopped => 44,
            Self::Contract => 59,
            Self::Unproven => 60,
            Self::PreviousUnverified => 64,
        }
    }
}

impl From<systemd_facts::placement::Refused> for Refused {
    fn from(refused: systemd_facts::placement::Refused) -> Self {
        Self::Unit(refused)
    }
}

impl From<BackupRefused> for Refused {
    fn from(refused: BackupRefused) -> Self {
        match refused {
            BackupRefused::Mismatch => Self::Mismatch,
            // The backup could not be made, read or published: the host's
            // failure. On the recovery path the caller turns it into 54.
            BackupRefused::Unavailable => Self::Stopped,
        }
    }
}

/// What the transaction did, as public facts only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Receipt {
    /// The artifact the installation now runs.
    pub(crate) artifact_digest: String,
    /// The instance that answered after the switch — never the previous one.
    pub(crate) runtime_instance_id: String,
    /// The leaf that served the proof.
    pub(crate) leaf_sha256: String,
    /// The contract the new Runtime announced.
    pub(crate) contract_digest: String,
}

/// The three unit roles in the released `serviceOrder`: the order a stop
/// goes in, timer first.
const ORDER: [Role; 3] = [Role::Timer, Role::Renew, Role::Service];

// ---------------------------------------------------------------------------
// The lock
// ---------------------------------------------------------------------------

/// The account's lock, taken before [`switch`] and held across it: the
/// SAME readable directory descriptors the transaction verifies and flocks.
///
/// The released program takes `flock -n` on the account's home (fd 9) and,
/// under a data root, on the storage directory (fd 7). Both are opened here
/// the way a directory is opened for a lock to be taken on it: read only, a
/// directory, never through a link. An `O_PATH` descriptor cannot be
/// flocked, so none is accepted.
///
/// Not `Debug`: a descriptor is a capability. The caller that builds one is
/// the HTTPS management entrance, and it is the only place a path is
/// resolved to this descriptor.
pub(crate) struct Lock {
    home: rustix::fd::OwnedFd,
    store: Option<rustix::fd::OwnedFd>,
}

impl Lock {
    /// Open the account's home for locking, and — under a data root — the
    /// storage directory too. Nothing is flocked here: [`switch`] takes the
    /// lock only once it has verified each descriptor names the directory
    /// the trusted layout says it must.
    pub(crate) fn open(home: &Path, store: Option<&Path>) -> Result<Self, Refused> {
        Ok(Self {
            home: lockable(home)?,
            store: store.map(lockable).transpose()?,
        })
    }

    /// Re-take the exclusive lock on both descriptors and prove each is the
    /// directory the layout names: same device and inode as the path's own
    /// `lstat`, a directory of this account. The store is additionally
    /// held to "writable by no one else", exactly as the released
    /// `lock_runtime_directory` holds it; the home's mode is not read, as
    /// the released lock does not read it (fd 9 is exempt there).
    pub(super) fn hold(&self, home: &Path, store: Option<&Path>, account: &impl Account) -> Result<(), Refused> {
        exclusive(&self.home)?;
        inode_is(&self.home, home)?;
        owned_directory(&self.home, account)?;
        match (store, &self.store) {
            (None, None) => (),
            (Some(path), Some(descriptor)) => {
                exclusive(descriptor)?;
                inode_is(descriptor, path)?;
                owned_directory(descriptor, account)?;
                let facts = fstat(descriptor).map_err(|_| Refused::Unsafe)?;
                if facts.st_mode & 0o022 != 0 {
                    return Err(Refused::Unsafe);
                }
            }
            // The layout and the lock disagree about which storage is
            // managed: not a state to run a transaction in.
            _ => return Err(Refused::Unsafe),
        }
        Ok(())
    }
}

/// Open a directory for a lock to be taken on it: read only, a directory,
/// never through a link. An `O_PATH` descriptor cannot be flocked, so the
/// descriptor is a readable one.
fn lockable(path: &Path) -> Result<rustix::fd::OwnedFd, Refused> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    openat(rustix::fs::CWD, path, flags, Mode::empty()).map_err(|_| Refused::Unsafe)
}

/// `flock(LOCK_EX | LOCK_NB)`: `48` when held elsewhere, `52` when the
/// kernel refuses for any other reason.
fn exclusive(descriptor: &impl rustix::fd::AsFd) -> Result<(), Refused> {
    match rustix::fs::flock(descriptor, FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(()),
        Err(rustix::io::Errno::WOULDBLOCK) => Err(Refused::InProgress),
        Err(_) => Err(Refused::Unsafe),
    }
}

/// The descriptor names the directory at `path`: same device and inode,
/// without following a link at the leaf.
fn inode_is(descriptor: &impl rustix::fd::AsFd, path: &Path) -> Result<(), Refused> {
    let held = fstat(descriptor).map_err(|_| Refused::Unsafe)?;
    let named = statat(rustix::fs::CWD, path, AtFlags::SYMLINK_NOFOLLOW).map_err(|_| Refused::Unsafe)?;
    if held.st_dev != named.st_dev || held.st_ino != named.st_ino {
        return Err(Refused::Unsafe);
    }
    Ok(())
}

/// The descriptor is a directory of this account.
fn owned_directory(descriptor: &impl rustix::fd::AsFd, account: &impl Account) -> Result<(), Refused> {
    let facts = fstat(descriptor).map_err(|_| Refused::Unsafe)?;
    if rustix::fs::FileType::from_raw_mode(facts.st_mode) != rustix::fs::FileType::Directory
        || facts.st_uid != account.euid()
    {
        return Err(Refused::Unsafe);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// The request
// ---------------------------------------------------------------------------

/// Everything the transaction needs, every field a fact the caller already
/// established. Nothing is read from the environment, from a marker or from
/// disk except to COMPARE.
///
/// Not `Debug`: it names an installation.
#[derive(Clone)]
pub(crate) struct Input {
    /// The trusted layout: where the home, the state directory and the unit
    /// directory are, and whether this is a data-root installation.
    pub(crate) layout: Layout,
    /// `layout(deviceId).base`: the directory `.upgrade-*` residues are
    /// kept under, and the state directory's parent. This account's own
    /// `0700`.
    pub(crate) base: PathBuf,
    /// The installation's device id. Must equal the record's.
    pub(crate) device_id: String,
    /// The endpoint the caller saved. The record's endpoint and port must
    /// equal these, or the installation is not the one being managed (61).
    pub(crate) endpoint_host: String,
    pub(crate) port: i64,
    /// The installed artifact the caller verified before requesting the switch.
    pub(crate) previous_artifact_digest: String,
    /// The artifact the installation is switching TO.
    pub(crate) artifact_digest: String,
    /// Files derived from the new artifact and the existing installation.
    pub(crate) derived_files: DerivedFiles,
    /// The contract the caller trusts, and the new Runtime must announce.
    pub(crate) contract_digest: String,
    /// The SHA-256 of the bearer the caller saved. Compared in constant time.
    pub(crate) token_sha256: String,
    /// The SHA-256 of the CA's DER the caller trusts.
    pub(crate) ca_sha256: String,
    /// The three unit sources of the artifact the installation runs NOW,
    /// rendered by the trusted caller for the record's artifact digest. The
    /// files on disk must equal these byte for byte before anything is
    /// touched: this is how the transaction knows the units it is about to
    /// stop are exactly the managed ones.
    pub(crate) previous_sources: Sources,
    /// The three unit sources of the artifact it switches TO, rendered the
    /// same way. Only a source that differs from `previous_sources` is
    /// published.
    pub(crate) next_sources: Sources,
    /// The instance observed before the switch, when the old service was
    /// active. The new Runtime must answer with ANOTHER id.
    pub(crate) previous_instance: Option<String>,
    /// The old contract independently observed before the switch. Required
    /// to prove recovery of a previously active service.
    pub(crate) previous_contract: Option<String>,
}

#[derive(Clone, Default)]
pub(crate) struct DerivedFiles {
    pub(crate) renew_script: Option<Vec<u8>>,
    pub(crate) run_profile: Option<Vec<u8>>,
    pub(crate) refresh_credential: bool,
}

/// The installation bound to the request: the record as read from disk and
/// the CA's bytes, bound once by their fingerprint and re-bound for every
/// probe (the anchor is consumed by each target it is given to, and
/// re-binding re-checks the fingerprint against the SAME bytes).
struct Bound {
    record: IdentityRecord,
    ca_pem: Vec<u8>,
}

/// Check the request and open its installation under the caller's lock.
fn installation<A: Account>(
    account: &A,
    lock: &Lock,
    input: &Input,
) -> Result<(Units, Directory, record::Installation), Refused> {
    if !(input.previous_artifact_digest != input.artifact_digest
        && crate::http::wire::digest(&input.previous_artifact_digest)
        && crate::http::wire::digest(&input.artifact_digest)
        && crate::http::wire::digest(&input.contract_digest)
        && crate::http::wire::digest(&input.token_sha256)
        && crate::http::wire::digest(&input.ca_sha256)
        && input.previous_contract.as_deref().is_none_or(super::super::wire::digest)
        && input.previous_instance.as_deref().is_none_or(super::super::wire::id)
        && input.derived_files.renew_script.as_ref().is_none_or(|script| !script.is_empty() && script.len() <= 64 * 1024)
        && input.derived_files.run_profile.as_ref().is_none_or(|profile| {
            profile.len() <= 64 * 1024 && super::super::RunProfile::from_bytes(profile).is_ok()
        }))
    {
        return Err(Refused::Mismatch);
    }
    let units = Units::derive(&input.device_id);
    // The backup and the state must share the same locked storage directory.
    if input.layout.state != input.base.join(&units.name) {
        return Err(Refused::Mismatch);
    }
    lock.hold(&input.layout.home, store_of(input), account)?;
    let base = verified(&input.base, Mode::from_raw_mode(0o700))?;
    let state = record::Installation::open_at(base.as_fd(), units.name.as_ref())
        .map_err(|_| Refused::Mismatch)?;
    refuse_residue(&base, &input.device_id, &state.record().endpoint_host, state.record().port)?;
    Ok((units, base, state))
}

/// Run the switch. The caller holds `lock` for the whole call.
pub(crate) fn switch<R: Runner, A: Account>(
    host: &Host<'_, R, A>,
    lock: &Lock,
    input: &Input,
) -> Result<Receipt, Refused> {
    let (units, base, state) = installation(host.account, lock, input)?;
    let bound = bind(input, &state, &input.previous_artifact_digest)?;
    let record = bound.record.clone();

    // ---- 4. Settled units, under the caller's previous sources ----------
    let before = settled_units(host, input, &units, SETTLE_LIMIT)?;
    if before[&Role::Service].active {
        prove_previous(input, &bound, state)?;
    }

    // ---- 5. Backup, then the switch itself ------------------------------
    let restore = RestoreRecord {
        device_id: record.device_id.clone(),
        endpoint_host: record.endpoint_host.clone(),
        port: record.port,
        previous_digest: record.artifact_digest.clone(),
        artifact_digest: input.artifact_digest.clone(),
        units: ORDER
            .iter()
            .map(|&role| {
                let facts = before[&role];
                (
                    units.unit(role).to_owned(),
                    UnitState {
                        exists: facts.exists,
                        loaded: facts.loaded,
                        needs_reload: facts.needs_reload,
                        enabled: facts.enabled,
                        active: facts.active,
                        failed: facts.failed,
                        transitioning: facts.transitioning,
                        external_stops: facts.external_stops,
                    },
                )
            })
            .collect(),
    };
    let targets = snapshot_targets(input, &units)?;
    let backup = Backup::take_with_record(base, targets, Some(&restore))?;
    let transaction = Transaction {
        host,
        lock,
        input,
        units: &units,
        bound: &bound,
        before: &before,
        backup,
        leaf_saved: false,
    };
    transaction.run()
}

/// Report an already deployed target only after proving its current state.
/// This does not resume a transaction whose recovery directory still exists.
pub(crate) fn confirm_completed<R: Runner, A: Account>(
    host: &Host<'_, R, A>,
    lock: &Lock,
    input: &Input,
) -> Result<Receipt, Refused> {
    let (units, _base, state) = installation(host.account, lock, input)?;
    let bound = bind(input, &state, &input.artifact_digest)?;
    check_deployed_units(host, input, &units)?;

    let directory = verified(&input.layout.state, Mode::from_raw_mode(0o700))?;
    let derived = &input.derived_files;
    let check = |name: &str, expected: &[u8]| {
        let bytes = crate::http::credentials::released_private_file_at(
            &directory.as_fd(), Path::new(name), expected.len() as u64,
        ).map_err(|_| Refused::Mismatch)?;
        if bytes != expected {
            return Err(Refused::Mismatch);
        }
        Ok(())
    };
    if let Some(script) = &derived.renew_script {
        check("renew.sh", script)?;
    }
    if let Some(profile) = &derived.run_profile {
        check("run-profile.json", profile)?;
    }
    if derived.refresh_credential {
        check("credential.sha256", format!("{}\n", bound.record.token_sha256()).as_bytes())?;
    }

    let proof = try_confirm(input, &bound, state)?.ok_or(Refused::Unproven)?;
    check_deployed_units(host, input, &units)?;
    Ok(receipt(input, &proof))
}

fn check_deployed_units<R: Runner, A: Account>(
    host: &Host<'_, R, A>, input: &Input, units: &Units,
) -> Result<(), Refused> {
    let facts = verify_all(host, input, units, &input.next_sources, Allow::loaded())?;
    if !facts[&Role::Service].active {
        return Err(Refused::Stopped);
    }
    Ok(())
}

/// Both layouts lock the state directory's parent in addition to the home.
fn store_of(input: &Input) -> Option<&Path> {
    Some(&input.base)
}

/// Open a directory the way the record reader holds one — `O_PATH`, never
/// through a link — and hand it to the snapshot slice, which reopens it
/// readably and verifies it ON ITS DESCRIPTOR. The state directory and the
/// base are held to the released `0700`; the unit directory to "this
/// account's own, writable by no one else", which is the released
/// `assertPersistentRegistryDirectory`'s rule for the leaf.
fn verified(path: &Path, mode: Mode) -> Result<Directory, Refused> {
    let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let owned = openat(rustix::fs::CWD, path, flags, Mode::empty()).map_err(|_| Refused::Mismatch)?;
    super::snapshot::directory(owned, mode).map_err(Refused::from)
}

/// Hold the installation to the caller's expectations. The order is the
/// released `upgrade()`'s: device, endpoint and port, the bearer, the CA.
fn bind(input: &Input, state: &record::Installation, expected_artifact: &str) -> Result<Bound, Refused> {
    let record = state.record();
    if record.device_id != input.device_id || record.artifact_digest != expected_artifact {
        return Err(Refused::Mismatch);
    }
    if record.endpoint_host != input.endpoint_host || record.port != input.port {
        return Err(Refused::Target);
    }
    // The bearer: SHA-256 of the token against the caller's fingerprint, in
    // constant time — the released `timingSafeEqual`.
    let supplied = record.token_sha256();
    if !bool::from(supplied.as_bytes().ct_eq(input.token_sha256.as_bytes())) {
        return Err(Refused::Token);
    }
    let pem = state.ca_pem().map_err(|_| Refused::Mismatch)?;
    // Bound once here, so a CA that is not the caller's is 61 before any
    // unit is touched; re-bound per probe from these same bytes.
    upgrade_auth::Anchor::bind(&pem, &input.ca_sha256).map_err(|_| Refused::Target)?;
    Ok(Bound {
        record: record.clone(),
        ca_pem: pem,
    })
}

/// Confirm the identity needed for rollback before any unit is stopped.
fn prove_previous(input: &Input, bound: &Bound, state: record::Installation) -> Result<(), Refused> {
    let instance = input.previous_instance.as_deref().ok_or(Refused::PreviousUnverified)?;
    let contract = input.previous_contract.as_deref().ok_or(Refused::PreviousUnverified)?;
    let record = &bound.record;
    let anchor = upgrade_auth::Anchor::bind(&bound.ca_pem, &input.ca_sha256)
        .map_err(|_| Refused::Target)?;
    let leaf = state.leaf_sha256().map_err(|_| Refused::PreviousUnverified)?;
    let target = upgrade_auth::Target::anchored(
        record.loopback().ok_or(Refused::Mismatch)?,
        anchor,
        &record.endpoint_host,
        &record.device_id,
        &leaf,
        contract,
    ).map_err(|_| Refused::PreviousUnverified)?;
    let proof = upgrade_auth::authenticate_blocking(
        &target, state.into_bearer().map_err(|_| Refused::PreviousUnverified)?,
    ).map_err(|_| Refused::PreviousUnverified)?;
    if proof.runtime_instance_id != instance {
        return Err(Refused::PreviousUnverified);
    }
    Ok(())
}

/// Authenticate using the leaf and bearer from the same installation read.
fn try_confirm(
    input: &Input,
    bound: &Bound,
    state: record::Installation,
) -> Result<Option<upgrade_auth::Proof>, Refused> {
    let record = &bound.record;
    let current = state.record();
    if current.device_id != input.device_id
        || current.artifact_digest != input.artifact_digest
        || current.endpoint_host != record.endpoint_host
        || current.port != record.port
        || current.bind_host != record.bind_host
        || !bool::from(current.token_sha256().as_bytes().ct_eq(input.token_sha256.as_bytes()))
    {
        return Err(Refused::Mismatch);
    }
    let leaf = state.leaf_sha256().map_err(|_| Refused::Mismatch)?;
    let address = record.loopback().ok_or(Refused::Mismatch)?;
    let anchor = upgrade_auth::Anchor::bind(&bound.ca_pem, &input.ca_sha256)
        .map_err(|_| Refused::Target)?;
    let mut target = upgrade_auth::Target::anchored(
        address,
        anchor,
        &record.endpoint_host,
        &record.device_id,
        &leaf,
        &input.contract_digest,
    )
    .map_err(|_| Refused::Mismatch)?;
    if let Some(previous) = &input.previous_instance {
        target = target.after_instance(previous.clone()).map_err(|_| Refused::Mismatch)?;
    }
    let bearer = state.into_bearer().map_err(|_| Refused::Mismatch)?;
    Ok(upgrade_auth::authenticate_blocking(&target, bearer).ok())
}

/// Every `.upgrade-XXXXXX` under the base is read through its
/// `restore.json`; one of the same device, or of the same endpoint and port,
/// is `54`.
pub(super) fn refuse_residue(
    base: &Directory,
    device_id: &str,
    endpoint_host: &str,
    port: i64,
) -> Result<(), Refused> {
    for location in super::snapshot::residue(base).map_err(|_| Refused::Recovery)? {
        let record = super::snapshot::restore_record(base, &location).map_err(|_| Refused::Recovery)?;
        // A residue without a record cannot be attributed; the released
        // program fails 54 on it too.
        let Some(record) = record else {
            return Err(Refused::Recovery);
        };
        let pending: serde_json::Value = serde_json::from_slice(&record).map_err(|_| Refused::Recovery)?;
        let Some(pending) = pending.as_object() else {
            return Err(Refused::Recovery);
        };
        let text = |key: &str| pending.get(key).and_then(serde_json::Value::as_str);
        let same_device = text("deviceId") == Some(device_id);
        let same_endpoint = text("endpointHost") == Some(endpoint_host)
            && pending.get("port").and_then(serde_json::Value::as_i64) == Some(port);
        if same_device || same_endpoint {
            return Err(Refused::Recovery);
        }
    }
    Ok(())
}

/// The released `settledUpgradeUnits`: every unit verified under
/// `previous_sources` with transitions allowed, polled until none is
/// transitioning, then `63`. Any external stop dependency is `55`.
fn settled_units<R: Runner, A: Account>(
    host: &Host<'_, R, A>,
    input: &Input,
    units: &Units,
    limit: Duration,
) -> Result<BTreeMap<Role, Facts>, Refused> {
    let deadline = Instant::now() + limit;
    loop {
        let facts = verify_all(host, input, units, &input.previous_sources, Allow::transitions())?;
        if facts.values().all(|facts| !facts.transitioning) {
            return Ok(facts);
        }
        if Instant::now() >= deadline {
            return Err(Refused::Busy);
        }
        std::thread::sleep(POLL);
    }
}

/// The three units verified at once, and held to the released removal
/// scope (`assertRemovalScope`): no unit may have a stop dependency outside
/// the installation — `55`.
fn verify_all<R: Runner, A: Account>(
    host: &Host<'_, R, A>,
    input: &Input,
    units: &Units,
    sources: &Sources,
    allow: Allow,
) -> Result<BTreeMap<Role, Facts>, Refused> {
    let mut facts = BTreeMap::new();
    for role in ORDER {
        facts.insert(
            role,
            systemd_facts::placement::verify(host, &input.layout, units, sources, role, allow.0)?
                .facts,
        );
    }
    if facts.values().any(|facts| facts.external_stops) {
        return Err(Refused::Unit(systemd_facts::placement::Refused::Unit(
            systemd_facts::Refused::Enablement,
        )));
    }
    Ok(facts)
}

/// The `allow*` switches of the released `exactUnit`, as the transaction
/// uses them: a dirty manager is reloaded, never refused, so `reload` is
/// always allowed; transitions are allowed only while settling.
struct Allow(systemd_facts::Allow);

impl Allow {
    fn transitions() -> Self {
        Self(systemd_facts::Allow {
            missing: false,
            reload: true,
            transition: true,
        })
    }

    fn settled() -> Self {
        Self(systemd_facts::Allow {
            missing: false,
            reload: true,
            transition: false,
        })
    }

    fn loaded() -> Self {
        Self(systemd_facts::Allow {
            missing: false,
            reload: false,
            transition: false,
        })
    }
}

/// The files the backup saves before anything is stopped: the four state
/// files and the three unit files, each under the directory it lives in.
///
/// The state directory is held to the released `0700`. The unit directory
/// is held to "this account's own, writable by no one else" — the released
/// `assertPersistentRegistryDirectory`'s rule for the leaf, which the
/// snapshot slice leaves to its caller because it is not an exact mode. So
/// it is checked HERE, on a descriptor opened never through a link, and the
/// mode that descriptor actually holds is then named to the slice, whose own
/// descriptor check becomes a restatement of this one.
fn snapshot_targets(input: &Input, units: &Units) -> Result<Vec<Target>, Refused> {
    let state = verified(&input.layout.state, Mode::from_raw_mode(0o700))?;
    let unit_directory = unit_directory(&input.layout.unit_directory)?;
    Ok(STATE_FILES
        .iter()
        .filter_map(|name| Target::new(&state, *name))
        .chain(ORDER.iter().filter_map(|role| Target::new(&unit_directory, units.unit(*role))))
        .collect())
}

/// The unit directory, opened readably and never through a link, verified
/// to be a directory of this account's that no one else may write, and
/// handed to the snapshot slice under the mode it actually has.
fn unit_directory(path: &Path) -> Result<Directory, Refused> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let opened = openat(rustix::fs::CWD, path, flags, Mode::empty()).map_err(|_| Refused::Mismatch)?;
    let facts = fstat(&opened).map_err(|_| Refused::Mismatch)?;
    if rustix::fs::FileType::from_raw_mode(facts.st_mode) != rustix::fs::FileType::Directory
        || facts.st_uid != rustix::process::geteuid().as_raw()
        || facts.st_mode & 0o022 != 0
    {
        return Err(Refused::Mismatch);
    }
    let mode = Mode::from_raw_mode(facts.st_mode & 0o777);
    super::snapshot::directory(opened, mode).map_err(Refused::from)
}

// ---------------------------------------------------------------------------
// The switch itself
// ---------------------------------------------------------------------------

/// One switch in progress, from the backup on. Holds everything the steps
/// need so that no step re-reads a path the earlier steps already verified.
struct Transaction<'a, R: Runner, A: Account> {
    host: &'a Host<'a, R, A>,
    lock: &'a Lock,
    input: &'a Input,
    units: &'a Units,
    bound: &'a Bound,
    /// The units as they were before the switch, under `previous_sources`.
    before: &'a BTreeMap<Role, Facts>,
    backup: Backup,
    leaf_saved: bool,
}

/// How far the switch got when something failed. The recovery that follows
/// depends on it, exactly as the released `jobRequested` / `startRequested`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reached {
    /// Nothing was stopped: the backup can simply be discarded.
    Intact,
    /// A stop was requested. Some or all units may already be stopped.
    Stopped,
    /// The new service was asked to start.
    Started,
}

impl<R: Runner, A: Account> Transaction<'_, R, A> {
    /// The released `switchUpgrade`, from the backup on. Every `?` before
    /// the first stop leaves the host exactly as it was; every `?` after it
    /// runs the released recovery.
    fn run(mut self) -> Result<Receipt, Refused> {
        match self.steps() {
            Ok(receipt) => {
                self.backup.discard().map_err(|_| Refused::Recovery)?;
                Ok(receipt)
            }
            // Nothing was stopped: the backup is simply removed.
            Err((Reached::Intact, refused)) => {
                let _ = self.backup.discard();
                Err(refused)
            }
            Err((reached, refused)) => self.recover(reached, refused),
        }
    }

    /// The released order, from the backup on. Each step returns how far it
    /// got, so a failure is recovered from the right place.
    fn steps(&mut self) -> Result<Receipt, (Reached, Refused)> {
        let refused = |refused| (Reached::Intact, refused);
        // A dirty manager is reloaded before anything is stopped.
        if self.before.values().any(|facts| facts.needs_reload) {
            self.reload().map_err(refused)?;
            // `recheck(false)`: the units are as they were, with no reload
            // still owed.
            let current = self.verify(&self.input.previous_sources, Allow::transitions()).map_err(refused)?;
            if current.values().any(|facts| facts.needs_reload) {
                return Err(refused(Refused::Mismatch));
            }
            self.unchanged(&current).map_err(refused)?;
        }

        // ---- 6. Stop -------------------------------------------------------
        self.stop(self.before).map_err(|r| (Reached::Stopped, r))?;
        self.lock
            .hold(&self.input.layout.home, store_of(self.input), self.host.account)
            .map_err(|r| (Reached::Stopped, r))?;
        let state_lock = self.lock_state().map_err(|r| (Reached::Stopped, r))?;
        self.backup.verify_current().map_err(|r| (Reached::Stopped, Refused::from(r)))?;
        self.read_verified_leaf(&state_lock).map_err(|r| (Reached::Stopped, r))?;
        let state = verified(&self.input.layout.state, Mode::from_raw_mode(0o700))
            .map_err(|r| (Reached::Stopped, r))?;
        let leaf_targets = LEAF_FILES.iter().filter_map(|name| Target::new(&state, *name));
        self.backup.extend(leaf_targets).map_err(|_| (Reached::Stopped, Refused::Recovery))?;
        self.leaf_saved = true;

        // ---- 7. Publish ----------------------------------------------------
        let updates = self.updates();
        let changed = !updates.is_empty();
        if changed {
            self.backup
                .apply(updates)
                .map_err(|r| (Reached::Stopped, Refused::from(r)))?;
        }
        self.backup.verify_current().map_err(|r| (Reached::Stopped, r.into()))?;
        // The unit's ExecStartPre and renew jobs take this same lock.
        drop(state_lock);
        if changed {
            self.reload().map_err(|r| (Reached::Stopped, r))?;
        }
        let current = self.verify(&self.input.next_sources, Allow::transitions()).map_err(|r| (Reached::Stopped, r))?;
        for role in ORDER {
            if current[&role].enabled != self.before[&role].enabled {
                return Err((Reached::Stopped, Refused::Unit(external_stop())));
            }
        }

        // ---- 8. Start and confirm -----------------------------------------
        if current[&Role::Service].failed {
            self.reset_failed().map_err(|r| (Reached::Started, r))?;
        }
        self.start_service().map_err(|r| (Reached::Started, r))?;
        self.confirm_new().map_err(|r| (Reached::Started, r))?;

        // ---- 9. The companions, and the final state ----------------------
        for role in [Role::Renew, Role::Timer] {
            if self.before[&role].active && !current[&role].active {
                self.start(role).map_err(|r| (Reached::Started, r))?;
            }
        }
        let after = self.verify(&self.input.next_sources, Allow::settled()).map_err(|r| (Reached::Started, r))?;
        for role in ORDER {
            let prior = self.before[&role];
            let expected_active = matches!(role, Role::Service) || prior.active;
            if after[&role].enabled != prior.enabled || after[&role].active != expected_active {
                return Err((Reached::Started, Refused::Stopped));
            }
        }
        // The managed renewal jobs may update their leaf and marker after
        // startup. All other files must still be the exact expected bytes.
        self.backup.verify_except(&LEAF_FILES).map_err(|r| (Reached::Started, r.into()))?;
        let proof = self.confirm_new().map_err(|r| (Reached::Started, r))?;
        Ok(receipt(self.input, &proof))
    }

    fn lock_state(&self) -> Result<rustix::fd::OwnedFd, Refused> {
        let path = &self.input.layout.state;
        let state = lockable(path)?;
        exclusive(&state)?;
        inode_is(&state, path)?;
        owned_directory(&state, self.host.account)?;
        Ok(state)
    }

    fn read_verified_leaf(&self, state: &impl rustix::fd::AsFd) -> Result<Vec<u8>, Refused> {
        let bundle = crate::http::credentials::released_private_file_at(
            state, Path::new(LEAF_FILES[0]), crate::http::tls::MAX_BUNDLE_BYTES,
        ).map_err(|_| Refused::Mismatch)?;
        let anchor = upgrade_auth::Anchor::bind(&self.bound.ca_pem, &self.input.ca_sha256)
            .map_err(|_| Refused::Target)?;
        anchor.verify_bundle(&bundle, &self.bound.record.endpoint_host).map_err(|_| Refused::Mismatch)?;
        Ok(bundle)
    }

    /// The published files that differ from what was there: the unit
    /// sources that changed, and `identity.json` with the new digest.
    fn updates(&self) -> Vec<(std::ffi::OsString, Option<Vec<u8>>)> {
        let mut updates = Vec::new();
        for role in ORDER {
            let name = self.units.unit(role);
            let previous = source_of(&self.input.previous_sources, name);
            let next = source_of(&self.input.next_sources, name);
            if previous != next {
                updates.push((name.into(), Some(next.to_vec())));
            }
        }
        if self.bound.record.artifact_digest != self.input.artifact_digest {
            let bytes = self.bound.record.for_artifact(&self.input.artifact_digest);
            updates.push(("identity.json".into(), Some(bytes)));
        }
        let derived = &self.input.derived_files;
        if let Some(script) = &derived.renew_script {
            updates.push(("renew.sh".into(), Some(script.clone())));
        }
        if let Some(profile) = &derived.run_profile {
            updates.push(("run-profile.json".into(), Some(profile.clone())));
        }
        if derived.refresh_credential {
            let digest = format!("{}\n", self.bound.record.token_sha256());
            updates.push(("credential.sha256".into(), Some(digest.into_bytes())));
        }
        updates
    }

    /// Hold a fresh verification to the state before the switch: `enabled`
    /// and `active` unchanged, as the released `recheck`.
    fn unchanged(&self, current: &BTreeMap<Role, Facts>) -> Result<(), Refused> {
        for role in ORDER {
            if current[&role].enabled != self.before[&role].enabled {
                return Err(Refused::Mismatch);
            }
            if current[&role].active != self.before[&role].active {
                return Err(Refused::Busy);
            }
        }
        Ok(())
    }

    fn verify(&self, sources: &Sources, allow: Allow) -> Result<BTreeMap<Role, Facts>, Refused> {
        verify_all(self.host, self.input, self.units, sources, allow)
    }

    // ---- The systemctl verbs, each one fixed argument vector ------------

    /// `stopManagedUnits`: timer → renew → service, each only when loaded.
    fn stop(&self, facts: &BTreeMap<Role, Facts>) -> Result<(), Refused> {
        for role in ORDER {
            if facts[&role].loaded {
                self.verb(&["stop", "--", self.units.unit(role)])?;
            }
        }
        Ok(())
    }

    fn start(&self, role: Role) -> Result<(), Refused> {
        self.verb(&["start", "--", self.units.unit(role)])
    }

    fn start_service(&self) -> Result<(), Refused> {
        self.start(Role::Service)
    }

    fn reset_failed(&self) -> Result<(), Refused> {
        self.verb(&["reset-failed", "--", self.units.unit(Role::Service)])
    }

    fn reload(&self) -> Result<(), Refused> {
        self.verb(&["daemon-reload"])
    }

    /// `is-active --quiet`: the released `ok` of a call made with
    /// `inspect = true`.
    fn is_active(&self, role: Role) -> Result<bool, Refused> {
        let exited = self.systemctl(&["is-active", "--quiet", "--", self.units.unit(role)])?;
        Ok(exited.success)
    }

    /// One verb through the bounded runner. A tool that cannot run, cannot
    /// finish in time, or exits non-zero is the manager refusing: the
    /// released `system()` fails `44`.
    fn verb(&self, arguments: &[&str]) -> Result<(), Refused> {
        let exited = self.systemctl(arguments)?;
        if exited.success {
            Ok(())
        } else {
            Err(Refused::Stopped)
        }
    }

    fn systemctl(&self, arguments: &[&str]) -> Result<systemd_facts::show::Exited, Refused> {
        let environment = crate::http::ssh_systemd_registry::bus_env(self.host.uid);
        let user_arguments: Vec<_> = std::iter::once("--user").chain(arguments.iter().copied()).collect();
        self.host
            .runner
            .run(
                systemd_facts::show::SYSTEMCTL,
                &user_arguments,
                MAX_REPLY,
                &environment,
                TOOL_LIMIT,
            )
            .map_err(|_| Refused::Stopped)
    }

    /// `waitForUpgradeRuntime` + `authenticateUpgradeRuntime`: wait — the
    /// released twenty-five seconds — for the service to be `is-active`
    /// and for the Runtime behind it to prove itself. One call does both,
    /// in the order the released program does them: the leaf is read from
    /// DISK (a renewal may have replaced it), the target is bound to that
    /// leaf, to the caller's contract and to "NOT the previous instance";
    /// `authenticate` then proves the served leaf, reads the anonymous
    /// identity, checks the instance differs, announces the contract and
    /// is `kind: "run"`. A service in `failed` ends the wait at once.
    fn confirm_new(&self) -> Result<upgrade_auth::Proof, Refused> {
        let deadline = Instant::now() + RUNTIME_LIMIT;
        loop {
            if let Some(proof) = self.try_confirm()? {
                if !self.is_active(Role::Service)? {
                    return Err(Refused::Stopped);
                }
                return Ok(proof);
            }
            if self.active_state_failed()? {
                return Err(Refused::Stopped);
            }
            if Instant::now() >= deadline {
                return Err(Refused::Stopped);
            }
            std::thread::sleep(POLL);
        }
    }

    /// One attempt: bind the disk leaf and authenticate once. `Ok(None)` is
    /// "not yet": the listener did not answer, the leaf was not the disk
    /// leaf, or the instance is still the previous one — all reasons to
    /// wait, exactly as the released `probeUpgradeIdentity(...).catch(() =>
    /// undefined)`. A contract the caller does not trust, or a Runtime
    /// that answered and did not prove itself, is final.
    fn try_confirm(&self) -> Result<Option<upgrade_auth::Proof>, Refused> {
        let state = record::Installation::open(&self.input.layout.state)
            .map_err(|_| Refused::Mismatch)?;
        try_confirm(self.input, self.bound, state)
    }

    /// `show(service).ActiveState === 'failed'`, over the manager's reply.
    fn active_state_failed(&self) -> Result<bool, Refused> {
        let shown = systemd_facts::show::show(
            self.host.runner,
            self.host.uid,
            self.units.service.as_str(),
            Role::Service,
            &self.units.service_order(),
        )
        .map_err(|_| Refused::Stopped)?;
        Ok(shown.failed)
    }

    /// The released recovery, from how far the switch got. All-or-nothing:
    /// the first step that fails makes the outcome `54`, and the backup is
    /// kept for a human — it is never discarded on this path.
    ///
    /// The order is the released `catch` of `switchUpgrade`:
    /// `upgradePaths`; if the new service was asked to start, `requireIdentity`
    /// and stop the new units; put back only what THIS transaction
    /// published (a file someone else changed is `46` → `54`); `restoreOld`,
    /// which starts every unit that was active before; then prove the old
    /// Runtime answers, and hold every unit to its prior state.
    fn recover(mut self, reached: Reached, refused: Refused) -> Result<Receipt, Refused> {
        if self.recover_steps(reached).is_err() || refused == Refused::Recovery {
            // A failed durable backup write still leaves a recovery record.
            // Keep it even if restoring the running state succeeded.
            return Err(Refused::Recovery);
        }
        self.backup.discard().map_err(|_| Refused::Recovery)?;
        Err(refused)
    }

    /// The steps of [`Self::recover`], each one able to refuse.
    fn recover_steps(&mut self, reached: Reached) -> Result<(), Refused> {
        if reached == Reached::Intact {
            return Ok(());
        }
        // `upgradePaths`: the directories the transaction wrote to are still
        // the trusted ones.
        self.lock
            .hold(&self.input.layout.home, store_of(self.input), self.host.account)?;
        if reached == Reached::Started {
            // A failed `Restart=always` service can still have a start
            // pending: the units are read with transitions allowed, and
            // every loaded one is stopped.
            let started = self.verify(&self.input.next_sources, Allow::transitions())?;
            self.stop(&started)?;
        }
        let state_lock = self.lock_state()?;
        if reached == Reached::Started && self.leaf_saved {
            // The managed startup may have published a renewed leaf. Restore
            // it only from a verified, stopped installation, and still check
            // that the observed bytes have not drifted before rollback.
            let leaf = self.read_verified_leaf(&state_lock)?;
            let marker = crate::http::credentials::released_private_file_at(
                &state_lock, Path::new(LEAF_FILES[1]), 256,
            );
            let marker = match marker {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(_) => return Err(Refused::Mismatch),
            };
            self.backup.note_service_write(LEAF_FILES[0].as_ref(), Some(leaf))?;
            self.backup.note_service_write(LEAF_FILES[1].as_ref(), marker)?;
        }
        // Files other than the managed leaf and marker can only be restored
        // if they still match our publications.
        match self.backup.rollback() {
            Ok(Restored::Original) => {}
            Ok(Restored::ChangedByAnother) => return Err(Refused::Mismatch),
            Err(error) => return Err(error.into()),
        }
        drop(state_lock);
        // `restoreOld`: the manager reads the restored files, and every unit
        // that was active before is started again — the service first, then
        // the companions — in the released order.
        self.reload()?;
        let restored = self.verify(&self.input.previous_sources, Allow::transitions())?;
        for role in ORDER {
            if restored[&role].enabled != self.before[&role].enabled {
                return Err(Refused::Unit(external_stop()));
            }
        }
        for role in [Role::Service, Role::Renew, Role::Timer] {
            let prior = self.before[&role];
            let current = restored[&role];
            if prior.active && !current.active {
                if current.failed {
                    self.verb(&["reset-failed", "--", self.units.unit(role)])?;
                }
                self.start(role)?;
            }
        }
        // The old Runtime must answer again. The released `restoreOld`
        // verifies it with `waitForUpgradeRuntime(record, ca,
        // previousIdentity?.contract_digest)` — the OLD contract, and no
        // instance requirement: a rollback asks that SOME Runtime of the old
        // contract is serving, never that it be the very process that was
        // stopped.
        if self.before[&Role::Service].active {
            self.wait_old()?;
        }
        if self.before[&Role::Timer].active && !self.is_active(Role::Timer)? {
            return Err(Refused::Stopped);
        }
        // `verifyUpgradeStates`: every unit back to its prior `enabled` and
        // `active`.
        let after = self.verify(&self.input.previous_sources, Allow::settled())?;
        for role in ORDER {
            let prior = self.before[&role];
            if after[&role].enabled != prior.enabled || after[&role].active != prior.active {
                return Err(Refused::Stopped);
            }
        }
        Ok(())
    }

    /// Confirm the restored service against its previous contract and the
    /// current disk leaf. A restarted service will have its own instance ID.
    fn wait_old(&self) -> Result<(), Refused> {
        let contract = self.input.previous_contract.as_deref().ok_or(Refused::Contract)?;
        let deadline = Instant::now() + RUNTIME_LIMIT;
        loop {
            let state = record::Installation::open(&self.input.layout.state)
                .map_err(|_| Refused::Mismatch)?;
            let leaf = state.leaf_sha256().map_err(|_| Refused::Mismatch)?;
            let record = &self.bound.record;
            let address = record.loopback().ok_or(Refused::Mismatch)?;
            let anchor = upgrade_auth::Anchor::bind(&self.bound.ca_pem, &self.input.ca_sha256)
                .map_err(|_| Refused::Target)?;
            let target = upgrade_auth::Target::anchored(
                address,
                anchor,
                &record.endpoint_host,
                &record.device_id,
                &leaf,
                contract,
            )
            .map_err(|_| Refused::Mismatch)?;
            let bearer = state.into_bearer().map_err(|_| Refused::Mismatch)?;
            if upgrade_auth::authenticate_blocking(&target, bearer).is_ok() && self.is_active(Role::Service)? {
                return Ok(());
            }
            if self.active_state_failed()? || Instant::now() >= deadline {
                return Err(Refused::Stopped);
            }
            std::thread::sleep(POLL);
        }
    }
}

/// The source of `name` among the three.
fn source_of<'a>(sources: &'a Sources, name: &str) -> &'a [u8] {
    match name.rsplit_once(".service").map(|(stem, _)| stem) {
        Some(stem) if stem.ends_with("-tls") => &sources.renew,
        Some(_) => &sources.service,
        None => &sources.timer,
    }
}

/// 55, as the released `assertRemovalScope` reports an enablement that
/// changed under it.
fn external_stop() -> systemd_facts::placement::Refused {
    systemd_facts::placement::Refused::Unit(systemd_facts::Refused::Enablement)
}

/// The public facts of a completed switch.
fn receipt(input: &Input, proof: &upgrade_auth::Proof) -> Receipt {
    Receipt {
        artifact_digest: input.artifact_digest.clone(),
        runtime_instance_id: proof.runtime_instance_id.clone(),
        leaf_sha256: proof.leaf_sha256.clone(),
        contract_digest: proof.contract_digest.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_independent_lock_cannot_take_the_same_directory() {
        let dir = tempfile::tempdir().expect("isolated directory");
        let first = lockable(dir.path()).expect("first descriptor");
        let second = lockable(dir.path()).expect("second descriptor");
        exclusive(&first).expect("acquire initial lock");
        assert_eq!(exclusive(&second), Err(Refused::InProgress));
        drop(first);
        exclusive(&second).expect("acquire after descriptor closes");
    }
}
