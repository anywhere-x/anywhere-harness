//! Upgrade the SSH-managed, MANUALLY started HTTPS Device from one Rust
//! package to another, for a host that runs no Node and has no systemd
//! between the account and the listener.
//!
//! This is the manual mode's counterpart of the released in-place switch
//! (`switchUpgrade`, and its Rust sibling in `transaction.rs`), reduced to
//! what a manual installation has: one state directory, one identity
//! record, one listener behind one control socket, and the account's
//! package store. It takes the account's lock the way `manual-start` and
//! `manual-stop` do — through [`super::manual_install::LockedStorage`] — so
//! every management action on this account is serialized by the same flock.
//!
//! # What is switched, and what is kept
//!
//! Exactly one member changes on the host: the `artifactDigest` of
//! `identity.json`. The device id, endpoint, port, root, bind host, bearer
//! and CA are the record's own, copied through
//! [`record::IdentityRecord::for_artifact`]. The leaf, the bundle, the
//! credential digest and the Run profile are never opened for writing. The
//! listener of the NEXT package is started from that package's own
//! executable in the account store, which the product published under its
//! archive digest; nothing is installed, copied or linked.
//!
//! # The trust anchor is the caller, never the host
//!
//! Every digest this subcommand acts on — both archive digests, both
//! executable digests, both contract digests — is a fact the product
//! recorded when it verified the package, and reaches this subcommand in
//! the request. The host only COMPARES: a package directory is held to the
//! caller's digests, and a Runtime is proved against the caller's contract.
//! The package directory's own `manifest.json` is read for one consistency
//! check and for nothing else: once unpacked, a manifest can be swapped,
//! and the archive marker cannot vouch for it again. The same is why the
//! old contract is never learned from the running old Runtime alone: the
//! proof it gives must EQUAL the caller's, or the upgrade is refused.
//!
//! # The order is the safety argument
//!
//! 1. **The lock is held** for the whole call, the one `install`, `start`
//!    and `stop` take, so no other management action interleaves.
//! 2. **Both packages are what the caller says they are.** For the previous
//!    and the next package alike: a directory named by the archive digest,
//!    this account's, `0700`; a regular executable whose real SHA-256
//!    equals the device marker, which equals the caller's device digest; an
//!    artifact marker equal to the directory's name; a manifest whose
//!    contract equals the caller's. A package that fails any check is `53`
//!    and nothing is touched.
//! 3. **The installation is the one the caller named.** Device, endpoint,
//!    port, root are the record's (`46`); the record's `artifactDigest`
//!    equals `previousArtifactDigest` (`46`); the record is manual.
//! 4. **Idempotent replay.** If the record already names the next package,
//!    the switch was done: the receipt reports what is running now, and
//!    nothing is started, stopped or written.
//! 5. **The old instance is learned before anything stops.** If the old
//!    Runtime is running, its authenticated proof — asked against the
//!    caller's OLD contract through [`manual_process::running_with`], and
//!    held to the Target's credential and CA — gives the instance id the
//!    new one must differ from. If it is not running, the switch keeps it
//!    that way.
//! 6. **Backup.** `identity.json` is saved under a `.upgrade-XXXXXX`
//!    directory with a `restore.json` naming this installation, through
//!    [`snapshot::Backup`], before a byte changes.
//! 7. **Stop, publish, start.** The old listener stops through its socket
//!    (only if it was running); the record is published atomically with
//!    the next digest; if the old Runtime was running, the next package's
//!    executable is started with the caller's next contract and proves
//!    itself over HTTPS. A stopped installation stays stopped.
//! 8. **The new instance is proved** against what step 5 learned: another
//!    instance id, the caller's contract, `kind: "run"`, the record's
//!    device. Otherwise `60`.
//! 9. **Commit.** The backup is discarded; nothing else changes.
//!
//! # Recovery keeps the state it found
//!
//! Once the old listener was stopped or the record published, ANY later
//! failure runs the same recovery: stop whatever listens now, put the
//! record back through the backup (which refuses to touch bytes another
//! writer changed), and — only if the old Runtime was running when the
//! upgrade began — start the PREVIOUS package's executable from inside
//! this process, under the lock this process holds, and prove it over
//! HTTPS against the caller's OLD contract. A recovered host reports the
//! original failure; only a recovery that could not finish is `54`, and
//! then the backup is kept for a human.
//!
//! The previous package is started by [`manual_process::start_with`] with
//! the executable the verified store entry names, never by running that
//! package's own `manual-start`: that subcommand takes the account's lock,
//! which this process holds, and would refuse with `48` against itself.
//!
//! # Fixed statuses, all from the released vocabulary
//!
//! `2` unusable request · `44` the host could not start or stop a listener,
//! or read a file it needed · `46` the record, marker, CA, credential,
//! package or contract is not the caller's · `47` the port is held by
//! another · `48` another action holds the account or the installation ·
//! `52` a storage directory is not what the layout requires · `53` a
//! package failed verification · `54` recovery could not finish, backup
//! kept · `60` a listener answered and did not prove itself · `65` the data
//! root is unusable · `68` the account home is unusable. Success is `0`.

use std::{
    ffi::OsString,
    io::{self, Read, Write},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    process::ExitCode,
};

use serde::{Deserialize, Serialize};

use super::{
    manual_install::{read_json, LockedStorage},
    manual_process::{self, Refused, Target},
    record,
    snapshot::{self, Backup, Directory},
};
use crate::http::active_leaf::upgrade_auth::Proof;

/// The account's package store, where the product publishes every Rust
/// Device package by archive digest: the path the upload script and the
/// management shell both use.
const ACCOUNT_STORE: &str = ".local/share/anywhere-device-runtime";
#[cfg(test)]
const PACKAGE_EXECUTABLE: &str = "bin/anywhere-device";
const PACKAGE_MANIFEST: &str = "manifest.json";
const MANIFEST_LIMIT: u64 = 8192;
const IDENTITY: &str = "identity.json";

/// Everything the caller already established: every field a fact the
/// product verified and recorded before it came here. Nothing is read from
/// the host except to COMPARE against it.
///
/// Not `Debug`: it names an installation and carries a credential digest.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    device_id: String,
    endpoint_host: String,
    port: u16,
    /// The SHA-256 of the CA's DER the caller trusts.
    ca_sha256: String,
    /// The SHA-256 of the bearer the caller saved.
    token_sha256: String,
    /// The archive digest of the package the installation runs NOW, as the
    /// product recorded it when it installed or last upgraded it.
    previous_artifact_digest: String,
    /// The executable digest the product verified for THAT package.
    previous_device_sha256: String,
    /// The contract THAT package announces, from the same trusted manifest.
    /// The running old Runtime must prove itself against it before anything
    /// stops, and a rollback proves the restored one against it again.
    previous_contract_digest: String,
    /// The archive digest of the package to switch TO, from the bundled
    /// package the product just verified.
    artifact_digest: String,
    /// The executable digest of THAT package, from the same manifest.
    device_sha256: String,
    /// The contract the next package announces, from the same manifest. The
    /// new Runtime must prove itself against exactly this.
    contract_digest: String,
}

/// What the caller gets back: the digest the record now names, whether a
/// Runtime is running, and — when one is — the proof it gave. Owned, so it
/// outlives the locals it was built from.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Receipt {
    artifact_digest: String,
    running: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    proof: Option<Proof>,
}

/// One verified package in the account store, HELD: the directory and the
/// executable that passed [`package::open_verified`]'s every rule, open on
/// descriptors this value keeps alive. A path is never resolved again after
/// verification — the executable is reached as `/proc/self/fd/<n>`, which
/// names the very file whose bytes were hashed.
///
/// Not `Debug`: it names a package.
struct Package {
    verified: super::package::Verified,
}

impl Package {
    /// The executable, as the one path that cannot drift: the kernel's own
    /// name for the open file. `execve` resolves it to the verified inode.
    fn executable(&self) -> PathBuf {
        PathBuf::from(format!(
            "/proc/self/fd/{}",
            fd_number(&self.verified.executable)
        ))
    }
}

/// How an upgrade ended. Every variant is one fixed released status; none
/// carries a path, a host or a byte of a saved file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Failure {
    /// `2`: the request is not usable.
    Argument,
    /// `44`: the host could not start or stop a listener, or read a file it needed.
    Unavailable,
    /// `46`: the record, marker, CA, credential, package or contract is not the caller's.
    Mismatch,
    /// `47`: the HTTPS port is held by someone else.
    PortInUse,
    /// `48`: another action holds the account or the installation.
    InProgress,
    /// `52`: a storage directory is not what the layout requires.
    UnsafeStorage,
    /// `53`: a package in the account store is not the one the caller verified.
    PackageRejected,
    /// `54`: recovery could not finish; the backup is kept.
    RecoveryRequired,
    /// `60`: a listener answered over HTTPS and did not prove itself.
    Unproven,
}

impl Failure {
    fn status(self) -> u8 {
        match self {
            Self::Argument => 2,
            Self::Unavailable => 44,
            Self::Mismatch => 46,
            Self::PortInUse => 47,
            Self::InProgress => 48,
            Self::UnsafeStorage => 52,
            Self::PackageRejected => 53,
            Self::RecoveryRequired => 54,
            Self::Unproven => 60,
        }
    }
}

impl From<Refused> for Failure {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::Mismatch => Self::Mismatch,
            Refused::Unavailable => Self::Unavailable,
            Refused::PortInUse => Self::PortInUse,
            Refused::InProgress => Self::InProgress,
            Refused::Unproven => Self::Unproven,
        }
    }
}

impl From<snapshot::Refused> for Failure {
    fn from(refused: snapshot::Refused) -> Self {
        match refused {
            snapshot::Refused::Mismatch => Self::Mismatch,
            _ => Self::Unavailable,
        }
    }
}

/// The entrance. No arguments; the request is the whole of stdin.
pub(super) fn upgrade(mut args: impl Iterator<Item = OsString>) -> ExitCode {
    if args.next().is_some() {
        return ExitCode::from(2);
    }
    match upgrade_from(io::stdin().lock(), io::stdout().lock()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(failure) => ExitCode::from(failure.status()),
    }
}

fn upgrade_from(input: impl Read, mut output: impl Write) -> Result<(), Failure> {
    let request: Request = read_json(input).map_err(|_| Failure::Argument)?;
    let receipt = upgrade_locked(&request)?;
    let mut line = serde_json::to_vec(&receipt).map_err(|_| Failure::Unavailable)?;
    line.push(b'\n');
    output
        .write_all(&line)
        .and_then(|()| output.flush())
        .map_err(|_| Failure::Unavailable)
}

/// Validate the request's shape before any lock or file is touched.
fn checked(request: &Request) -> Result<(), Failure> {
    let digest = |value: &str| crate::http::wire::digest(value);
    if !record::device_id(&request.device_id)
        || !record::endpoint_host(&request.endpoint_host)
        || request.port == 0
        || !digest(&request.ca_sha256)
        || !digest(&request.token_sha256)
        || !digest(&request.previous_artifact_digest)
        || !digest(&request.previous_device_sha256)
        || !digest(&request.previous_contract_digest)
        || !digest(&request.artifact_digest)
        || !digest(&request.device_sha256)
        || !digest(&request.contract_digest)
    {
        return Err(Failure::Argument);
    }
    Ok(())
}

/// Everything the switch learned before anything changed, kept so recovery
/// can put the host back the way it found it. Not `Debug`.
struct Found {
    /// The previous package, verified and HELD in the store: what a rollback
    /// starts. Kept open here so the executable it names stays the one that
    /// was verified, for as long as a rollback might still need it.
    previous: Package,
    /// What the upgrade learned about the old Runtime, as plain facts.
    old: OldRuntime,
}

/// The old Runtime as the upgrade found it. Plain data, so the decisions
/// that only read it can be made — and tested — without a package held.
struct OldRuntime {
    /// The caller's contract for the previous package.
    previous_contract: String,
    /// The caller's contract for the NEXT package: what a listener started
    /// from the record as published during the switch would announce.
    next_contract: String,
    /// Whether the old Runtime was running when the upgrade began.
    was_running: bool,
    /// Its instance id, when one was running: the new one must differ.
    previous_instance: Option<String>,
}

fn upgrade_locked(request: &Request) -> Result<Receipt, Failure> {
    checked(request)?;
    let scope = LockedStorage::open().map_err(storage_failure)?;
    let home = crate::local_ipc::account_home()
        .and_then(|home| home.canonicalize().ok())
        .ok_or(Failure::UnsafeStorage)?;
    let store = home.join(ACCOUNT_STORE);

    // Step 2: both packages are what the caller says, before anything is opened
    // that could be changed. A refused package touches nothing.
    let previous = verify_package(
        &store,
        &request.previous_artifact_digest,
        &request.previous_device_sha256,
        &request.previous_contract_digest,
    )?;
    let next = verify_package(
        &store,
        &request.artifact_digest,
        &request.device_sha256,
        &request.contract_digest,
    )?;
    let target = Target {
        device_id: request.device_id.clone(),
        endpoint_host: request.endpoint_host.clone(),
        port: i64::from(request.port),
        ca_sha256: request.ca_sha256.clone(),
        token_sha256: request.token_sha256.clone(),
    };
    let name = record::layout_name(&request.device_id);
    let state = scope.base.join(&name);

    // Step 3: the installation is the caller's, is manual, and runs the previous package.
    let installation = record::Installation::open(&state).map_err(|_| Failure::Mismatch)?;
    let state_directory =
        private_directory_at(scope.directory.as_fd(), std::ffi::OsStr::new(&name))?;
    super::manual_install::require_manual(&state_directory).map_err(storage_failure)?;
    let record = installation.record();
    if record.device_id != target.device_id
        || record.endpoint_host != target.endpoint_host
        || record.port != target.port
        || record.root != scope.root
    {
        return Err(Failure::Mismatch);
    }
    let current = record.artifact_digest.clone();
    let new_record = record.for_artifact(&request.artifact_digest);
    drop(installation);

    // A recovery residue of THIS installation — a `.upgrade-*` directory its
    // own `restore.json` names by device or by endpoint — means an earlier
    // upgrade did not finish recovering. Nothing may be switched on top of
    // it, not even a replay: the residue is the human's to judge, and the
    // answer is the released `54`.
    super::transaction::refuse_residue(
        &scope.directory,
        &request.device_id,
        &request.endpoint_host,
        i64::from(request.port),
    )
    .map_err(|_| Failure::RecoveryRequired)?;

    // Step 4: a replay of a completed upgrade reports what is, and starts nothing.
    // The record already names the next package, so the Runtime, if any, is the next
    // one and is proved against the caller's NEXT contract.
    if current == request.artifact_digest {
        let proof = manual_process::running_with(&state, &target, &request.contract_digest)?;
        return Ok(Receipt {
            artifact_digest: request.artifact_digest.clone(),
            running: proof.is_some(),
            proof,
        });
    }
    if current != request.previous_artifact_digest {
        return Err(Failure::Mismatch);
    }

    // Step 5: learn the old instance before anything stops. The question is
    // asked against the caller's OLD contract — never this build's, which a
    // previous package need not announce — and the proof's device must be the
    // record's. A running old Runtime that does not prove itself against the
    // caller's OLD contract means the host is not the one the caller described:
    // nothing is touched.
    let previous_proof =
        manual_process::running_with(&state, &target, &request.previous_contract_digest)?;
    let found = match previous_proof {
        Some(proof)
            if proof.device_id == request.device_id
                && proof.contract_digest == request.previous_contract_digest =>
        {
            Found {
                previous,
                old: OldRuntime {
                    previous_contract: request.previous_contract_digest.clone(),
                    next_contract: request.contract_digest.clone(),
                    was_running: true,
                    previous_instance: Some(proof.runtime_instance_id),
                },
            }
        }
        Some(_) => return Err(Failure::Unproven),
        None => Found {
            previous,
            old: OldRuntime {
                previous_contract: request.previous_contract_digest.clone(),
                next_contract: request.contract_digest.clone(),
                was_running: false,
                previous_instance: None,
            },
        },
    };

    // Step 6: the backup, before a byte changes. The backup lives under the
    // storage directory the lock already holds, so the storage handle is
    // handed over whole; nothing after this point needs the path it came from.
    let identity =
        snapshot::Target::new(&state_directory, IDENTITY).ok_or(Failure::UnsafeStorage)?;
    let restore = snapshot::RestoreRecord {
        device_id: request.device_id.clone(),
        endpoint_host: request.endpoint_host.clone(),
        port: i64::from(request.port),
        previous_digest: request.previous_artifact_digest.clone(),
        artifact_digest: request.artifact_digest.clone(),
        units: Vec::new(),
    };
    let mut backup = Backup::take_with_record(scope.directory, [identity], Some(&restore))?;

    // Steps 7 and 8: stop, publish, start, prove. Until the old listener is
    // stopped nothing on the host has changed — the record still names the old
    // package — so a stop that fails is answered by what can still be PROVEN
    // about the old Runtime, never by trying to recover a host that was not
    // changed. Any failure AFTER the stop recovered first.
    if let Err(failure) = stop_old(&state, &target, &found) {
        return Err(stopped_despite(&state, &target, &found, backup, failure));
    }
    let proof = match switch(
        &state,
        &target,
        &mut backup,
        &new_record,
        &next,
        &request.contract_digest,
        &found,
    ) {
        Ok(proof) => proof,
        Err(failure) => return Err(recover(&state, &target, backup, &found, failure)),
    };
    let proof = match proof {
        // A stopped installation stayed stopped: the record alone was switched, and
        // there is no instance to prove. The receipt says so.
        None => {
            backup.discard().map_err(|_| Failure::RecoveryRequired)?;
            return Ok(Receipt {
                artifact_digest: request.artifact_digest.clone(),
                running: false,
                proof: None,
            });
        }
        Some(proof) => proof,
    };
    if !proved_new(&proof, request, &found.old) {
        return Err(recover(&state, &target, backup, &found, Failure::Unproven));
    }

    // Step 9: commit.
    backup.discard().map_err(|_| Failure::RecoveryRequired)?;
    Ok(Receipt {
        artifact_digest: request.artifact_digest.clone(),
        running: true,
        proof: Some(proof),
    })
}

/// Stop the old listener, only if one was running. Until this succeeds
/// nothing on the host has changed, so no recovery is owed.
fn stop_old(state: &Path, target: &Target, found: &Found) -> Result<(), Failure> {
    if found.old.was_running {
        manual_process::stop(state, target)?;
    }
    Ok(())
}

/// The answer to a stop that failed, decided by what can still be PROVEN
/// about the old Runtime — never by recovering a host that was not changed.
///
/// The record was not published and nothing was started, so the only open
/// question is whether the old Runtime is still the one the upgrade began
/// with. Asked once more, against the caller's OLD contract:
///
/// * **The same instance answers** (`Some(proof)` with the instance id step 5
///   learned): the old Runtime is untouched, the stop simply did not take.
///   The backup is discarded — there is nothing it would restore — and the
///   stop's own refusal is the caller's answer.
/// * **Anything else** — no listener, another instance, a listener still
///   `starting`, a host that could not answer: the running state is not
///   known. The backup is KEPT as the record of what was about to change, and
///   the answer is `54`.
///
/// An installation that was not running has nothing to prove: the stop did
/// not run, and this is not reached.
fn stopped_despite(
    state: &Path,
    target: &Target,
    found: &Found,
    backup: Backup,
    failure: Failure,
) -> Failure {
    let Some(previous_instance) = &found.old.previous_instance else {
        return failure;
    };
    let answered = manual_process::running_with(state, target, &found.old.previous_contract)
        .map(|proof| proof.map(|proof| proof.runtime_instance_id));
    let answered = match &answered {
        Ok(proof) => Ok(proof.as_deref()),
        Err(refused) => Err(refused),
    };
    settle_stop_failure(answered, previous_instance, backup, failure)
}

/// [`stopped_despite`]'s decision, on the observation alone: the instance id
/// that answered the second question, if one did and it could be read.
fn settle_stop_failure(
    answered: Result<Option<&str>, &Refused>,
    previous_instance: &str,
    backup: Backup,
    failure: Failure,
) -> Failure {
    let unchanged = matches!(answered, Ok(Some(instance)) if instance == previous_instance);
    if !unchanged {
        return Failure::RecoveryRequired;
    }
    backup
        .discard()
        .map_or(Failure::RecoveryRequired, |()| failure)
}

/// Publish, then start (only if the old Runtime was running). From here on
/// the host has changed, and the caller recovers on any failure.
/// `None` when the installation was stopped and stays so.
fn switch(
    state: &Path,
    target: &Target,
    backup: &mut Backup,
    new_record: &[u8],
    next: &Package,
    contract_digest: &str,
    found: &Found,
) -> Result<Option<Proof>, Failure> {
    backup.apply([(OsString::from(IDENTITY), Some(new_record.to_vec()))])?;
    if !found.old.was_running {
        return Ok(None);
    }
    manual_process::start_with(state, target, &next.executable(), contract_digest)
        .map_err(Failure::from)
        .map(Some)
}

/// The proof the next Runtime gave is the one the caller asked for: another
/// instance than the old one when there was one, the caller's contract,
/// `kind: "run"`, the record's device.
fn proved_new(proof: &Proof, request: &Request, old: &OldRuntime) -> bool {
    proof.device_id == request.device_id
        && proof.contract_digest == request.contract_digest
        && proof.kind == "run"
        && old
            .previous_instance
            .as_ref()
            .is_none_or(|previous| previous != &proof.runtime_instance_id)
}

/// Put the host back the way it was found, then report the original failure.
/// Only a recovery that could not finish is `54`; then the backup is kept.
/// Always a failure: a recovered host still did not upgrade.
fn recover(
    state: &Path,
    target: &Target,
    mut backup: Backup,
    found: &Found,
    failure: Failure,
) -> Failure {
    if recover_to(state, target, &mut backup, found).is_err() {
        return Failure::RecoveryRequired;
    }
    // A completed recovery must retire its backup so a later upgrade can proceed.
    backup
        .discard()
        .map_or(Failure::RecoveryRequired, |()| failure)
}

/// Stop whatever listens now, put the record back, and — when the old Runtime
/// was running — start the PREVIOUS package from inside this process, under
/// the lock this process holds, and prove it against the caller's OLD contract.
///
/// The record is put back only once nothing listens: the stop succeeded, or a
/// stop that could not confirm it is contradicted by the control socket —
/// asked once more — answering that no listener is there. A stop refused
/// because another starter holds the installation, or one that timed out with
/// the listener still answering, is NOT swallowed: a listener started from the
/// NEXT package may be live against a record that still names it, and putting
/// the old record under it is exactly the mismatch recovery exists to prevent.
/// The backup is kept and the answer is `54`.
fn recover_to(state: &Path, target: &Target, backup: &mut Backup, found: &Found) -> Result<(), ()> {
    if !nothing_listens(state, target, found) {
        return Err(());
    }
    match backup.rollback() {
        Ok(snapshot::Restored::Original) => {}
        _ => return Err(()),
    }
    if !found.old.was_running {
        return Ok(());
    }
    // The old package's executable, started by THIS process: its own
    // `manual-start` would take the account's lock — held here — and refuse
    // against itself.
    match manual_process::start_with(
        state,
        target,
        &found.previous.executable(),
        &found.old.previous_contract,
    ) {
        Ok(proof)
            if proof.device_id == target.device_id
                && proof.contract_digest == found.old.previous_contract =>
        {
            Ok(())
        }
        _ => Err(()),
    }
}

/// Whether nothing listens for the installation now, established by a stop
/// that succeeded or by the control socket's own answer that no listener is
/// there — never by ignoring a refusal. The record at this point names the
/// NEXT package, so a listener, if one were live, would be the next one and
/// be asked by the caller's NEXT contract; `None` means absent whatever the
/// contract.
fn nothing_listens(state: &Path, target: &Target, found: &Found) -> bool {
    let stopped = manual_process::stop(state, target);
    let answered = || {
        manual_process::running_with(state, target, &found.old.next_contract)
            .map(|proof| proof.is_some())
    };
    settles_nothing_listens(&stopped, answered())
}

/// [`nothing_listens`]'s decision, on the two observations alone. A stop that
/// succeeded settles it. A stop that did not is settled only by an explicit
/// "nothing is running"; a listener that answers, a starter that holds the
/// installation, or a host that could not answer all leave it unsettled.
fn settles_nothing_listens(stopped: &Result<(), Refused>, answered: Result<bool, Refused>) -> bool {
    match stopped {
        Ok(()) => true,
        Err(_) => matches!(answered, Ok(false)),
    }
}

/// `65`/`68` are the storage's own statuses from `LockedStorage`; the rest of
/// its vocabulary is shared with this module's.
fn storage_failure(status: u8) -> Failure {
    match status {
        46 => Failure::Mismatch,
        48 => Failure::InProgress,
        52 => Failure::UnsafeStorage,
        _ => Failure::Unavailable,
    }
}

/// A private subdirectory of a held directory, verified `0700` on its
/// descriptor. The rule `manual_install` applies to the state directory.
fn private_directory_at(
    parent: impl rustix::fd::AsFd,
    name: &std::ffi::OsStr,
) -> Result<Directory, Failure> {
    let directory = rustix::fs::openat(
        parent,
        name,
        rustix::fs::OFlags::PATH
            | rustix::fs::OFlags::DIRECTORY
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )
    .map_err(|_| Failure::Mismatch)?;
    snapshot::directory(directory, rustix::fs::Mode::from_raw_mode(0o700))
        .map_err(|_| Failure::Mismatch)
}

/// Hold one package of the account store to the caller's digests, and read
/// the one fact this module adds to [`package::open_verified`]'s answer:
/// whether the directory manifest's contract equals the caller's.
///
/// The package rules — directory, markers, `bin/`, executable — are
/// [`package`]'s, shared with the systemd switch, and every one of them is
/// decided on the descriptors [`package::open_verified`] hands back. This
/// function opens nothing of its own: the manifest is read THROUGH the held
/// package directory, so it is the directory that was verified, not another
/// open of the path that happened to lead there.
///
/// The manifest is a consistency check, never a source: once unpacked it
/// can be swapped, and the archive marker cannot vouch for it again. The
/// contract a Runtime is proved against is the caller's.
fn verify_package(
    store: &Path,
    artifact_digest: &str,
    device_sha256: &str,
    contract_digest: &str,
) -> Result<Package, Failure> {
    let refused = Failure::PackageRejected;
    let verified = super::package::open_verified(&super::package::Package {
        base: store,
        archive_sha256: artifact_digest,
        device_sha256,
    })
    .map_err(|_| refused)?;

    let manifest = read_private(&verified.directory, PACKAGE_MANIFEST, MANIFEST_LIMIT)?;
    let announced = serde_json::from_slice::<serde_json::Value>(&manifest)
        .ok()
        .and_then(|value| {
            value
                .get("device_protocol")?
                .get("contract_digest")?
                .as_str()
                .map(str::to_owned)
        })
        .ok_or(refused)?;
    if announced != contract_digest {
        return Err(refused);
    }
    Ok(Package { verified })
}

/// Read an owner-private file (`0600`, this account, regular, within `limit`)
/// through a held directory, never following a link at the leaf.
fn read_private(
    directory: impl rustix::fd::AsFd,
    name: &str,
    limit: u64,
) -> Result<Vec<u8>, Failure> {
    crate::http::credentials::released_private_file_at(directory, Path::new(name), limit)
        .map_err(|_| Failure::PackageRejected)
}

fn fd_number(fd: impl rustix::fd::AsFd) -> u32 {
    fd.as_fd().as_raw_fd() as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn request() -> serde_json::Value {
        serde_json::json!({
            "deviceId": "fixture.upgrade.1",
            "endpointHost": "127.0.0.1",
            "port": 8443,
            "caSha256": HEX,
            "tokenSha256": "1".repeat(64),
            "previousArtifactDigest": "2".repeat(64),
            "previousDeviceSha256": "3".repeat(64),
            "previousContractDigest": "4".repeat(64),
            "artifactDigest": "5".repeat(64),
            "deviceSha256": "6".repeat(64),
            "contractDigest": "7".repeat(64),
        })
    }

    fn encode(value: &serde_json::Value) -> Vec<u8> {
        serde_json::to_vec(value).expect("fixture JSON")
    }

    fn proof(instance: &str, contract: &str) -> Proof {
        Proof {
            leaf_sha256: HEX.to_owned(),
            device_id: "fixture.upgrade.1".to_owned(),
            runtime_instance_id: instance.to_owned(),
            contract_digest: contract.to_owned(),
            kind: "run".to_owned(),
            request_id: "fixture-request".to_owned(),
            request_fingerprint: HEX.to_owned(),
        }
    }

    /// The old Runtime as an upgrade might have found it, as plain facts.
    fn found(was_running: bool, previous_instance: Option<&str>) -> OldRuntime {
        OldRuntime {
            previous_contract: "4".repeat(64),
            next_contract: "7".repeat(64),
            was_running,
            previous_instance: previous_instance.map(str::to_owned),
        }
    }

    #[test]
    fn a_well_formed_request_is_accepted_and_every_digest_field_is_required() {
        let parsed: Request = serde_json::from_slice(&encode(&request())).expect("request parses");
        assert_eq!(checked(&parsed), Ok(()));
        for field in [
            "caSha256",
            "tokenSha256",
            "previousArtifactDigest",
            "previousDeviceSha256",
            "previousContractDigest",
            "artifactDigest",
            "deviceSha256",
            "contractDigest",
        ] {
            let mut damaged = request();
            damaged[field] = serde_json::json!("not-a-digest");
            let parsed: Request =
                serde_json::from_slice(&encode(&damaged)).expect("request parses");
            assert_eq!(checked(&parsed), Err(Failure::Argument), "{field}");
        }
        for field in [
            "previousDeviceSha256",
            "previousContractDigest",
            "deviceSha256",
            "contractDigest",
        ] {
            let mut missing = request();
            missing.as_object_mut().expect("object").remove(field);
            assert!(
                serde_json::from_slice::<Request>(&encode(&missing)).is_err(),
                "missing {field}"
            );
        }
        let mut unknown = request();
        unknown["root"] = serde_json::json!("/tmp/another-root");
        assert!(serde_json::from_slice::<Request>(&encode(&unknown)).is_err());
        let mut port = request();
        port["port"] = serde_json::json!(0);
        let parsed: Request = serde_json::from_slice(&encode(&port)).expect("request parses");
        assert_eq!(checked(&parsed), Err(Failure::Argument));
    }

    #[test]
    fn the_request_reader_refuses_an_oversized_body() {
        // `read_json`'s own bound, as `manual_install` applies it to every management request.
        let oversized = vec![b' '; 16 * 1024 + 1];
        assert!(read_json::<Request>(oversized.as_slice()).is_err());
    }

    #[test]
    fn every_failure_is_one_released_status_and_the_process_vocabulary_maps_onto_it() {
        assert_eq!(Failure::Argument.status(), 2);
        assert_eq!(Failure::Unavailable.status(), 44);
        assert_eq!(Failure::Mismatch.status(), 46);
        assert_eq!(Failure::PortInUse.status(), 47);
        assert_eq!(Failure::InProgress.status(), 48);
        assert_eq!(Failure::UnsafeStorage.status(), 52);
        assert_eq!(Failure::PackageRejected.status(), 53);
        assert_eq!(Failure::RecoveryRequired.status(), 54);
        assert_eq!(Failure::Unproven.status(), 60);
        for (refused, failure) in [
            (Refused::Mismatch, Failure::Mismatch),
            (Refused::Unavailable, Failure::Unavailable),
            (Refused::PortInUse, Failure::PortInUse),
            (Refused::InProgress, Failure::InProgress),
            (Refused::Unproven, Failure::Unproven),
        ] {
            assert_eq!(Failure::from(refused), failure);
        }
        // The storage's own statuses, as `LockedStorage::open` reports them.
        assert_eq!(storage_failure(46), Failure::Mismatch);
        assert_eq!(storage_failure(48), Failure::InProgress);
        assert_eq!(storage_failure(52), Failure::UnsafeStorage);
        assert_eq!(storage_failure(65), Failure::Unavailable);
    }

    #[test]
    fn the_new_proof_must_be_another_instance_on_the_callers_contract_for_this_device() {
        let parsed: Request = serde_json::from_slice(&encode(&request())).expect("request parses");
        let old = proof("old-instance", &"4".repeat(64));
        let fresh = proof("new-instance", &"7".repeat(64));
        // An old Runtime was running: the new one must be another instance.
        assert!(proved_new(
            &fresh,
            &parsed,
            &found(true, Some(&old.runtime_instance_id))
        ));
        assert!(!proved_new(
            &old,
            &parsed,
            &found(true, Some(&old.runtime_instance_id))
        ));
        // Nothing was running: any instance is a new one, but it is still held to the contract.
        assert!(proved_new(&fresh, &parsed, &found(false, None)));
        assert!(!proved_new(
            &proof("new-instance", &"4".repeat(64)),
            &parsed,
            &found(false, None)
        ));
        // The caller's contract, `kind: run`, the record's device.
        assert!(!proved_new(
            &proof("new-instance", &"0".repeat(64)),
            &parsed,
            &found(true, Some("old-instance"))
        ));
        let mut file_only = proof("new-instance", &"7".repeat(64));
        file_only.kind = "file".to_owned();
        assert!(!proved_new(&file_only, &parsed, &found(false, None)));
        let mut other_device = proof("new-instance", &"7".repeat(64));
        other_device.device_id = "fixture.other".to_owned();
        assert!(!proved_new(&other_device, &parsed, &found(false, None)));
    }

    #[test]
    fn the_receipt_names_the_record_digest_and_omits_a_proof_when_nothing_runs() {
        let stopped = Receipt {
            artifact_digest: "5".repeat(64),
            running: false,
            proof: None,
        };
        assert_eq!(
            serde_json::to_value(&stopped).expect("serializes"),
            serde_json::json!({
                "artifactDigest": "5".repeat(64), "running": false,
            })
        );
        let running = Receipt {
            artifact_digest: "5".repeat(64),
            running: true,
            proof: Some(proof("i", "c")),
        };
        let value = serde_json::to_value(&running).expect("serializes");
        assert_eq!(value["running"], true);
        // `Proof` serializes in its own snake_case, the same line `manual-start` prints
        // and the product's `rustManualProof` reads.
        assert_eq!(value["proof"]["runtime_instance_id"], "i");
        assert!(value["proof"].get("runtimeInstanceId").is_none());
    }

    #[test]
    fn the_entrance_takes_no_arguments() {
        assert_eq!(upgrade(["extra".into()].into_iter()), ExitCode::from(2));
    }

    // ---- A stop that failed (D3) ----

    /// A backup of nothing, under a private directory: `discard` removes the
    /// `.upgrade-*` directory it made, which is the only side effect the
    /// decision below has.
    #[cfg(target_os = "linux")]
    fn empty_backup() -> (Backup, tempfile::TempDir) {
        use rustix::fs::{openat, Mode, OFlags};
        use std::os::unix::fs::PermissionsExt;

        let home = tempfile::tempdir().expect("isolated home");
        std::fs::set_permissions(home.path(), std::fs::Permissions::from_mode(0o700))
            .expect("chmod");
        let owned = openat(
            rustix::fs::CWD,
            home.path(),
            OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .expect("open home");
        let directory =
            snapshot::directory(owned, Mode::from_raw_mode(0o700)).expect("verified home");
        let backup = Backup::take(directory, []).expect("backup");
        assert_eq!(
            upgrade_residues(home.path()),
            1,
            "the backup made its directory"
        );
        (backup, home)
    }

    #[cfg(target_os = "linux")]
    fn upgrade_residues(path: &Path) -> usize {
        std::fs::read_dir(path)
            .map(|entries| {
                entries
                    .filter_map(Result::ok)
                    .filter(|entry| entry.file_name().to_string_lossy().starts_with(".upgrade-"))
                    .count()
            })
            .unwrap_or(0)
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_stop_is_answered_by_the_old_refusal_only_when_the_same_instance_is_proved() {
        // Same instance answers: the old Runtime is untouched, the refusal is the stop's own.
        for failure in [Failure::Unavailable, Failure::InProgress, Failure::Mismatch] {
            let (backup, home) = empty_backup();
            assert_eq!(
                settle_stop_failure(Ok(Some("old-instance")), "old-instance", backup, failure),
                failure
            );
            assert_eq!(upgrade_residues(home.path()), 0, "discarded on {failure:?}");
        }
        // An ambiguous stop keeps the upgrade backup until the operator can inspect it.
        for answered in [
            Ok(None),
            Ok(Some("another-instance")),
            Ok(Some("")),
            Err(&Refused::InProgress),
            Err(&Refused::Unavailable),
            Err(&Refused::Mismatch),
            Err(&Refused::Unproven),
            Err(&Refused::PortInUse),
        ] {
            let (backup, home) = empty_backup();
            assert_eq!(
                settle_stop_failure(answered, "old-instance", backup, Failure::Unavailable),
                Failure::RecoveryRequired,
                "{answered:?}"
            );
            assert_eq!(upgrade_residues(home.path()), 1, "kept on {answered:?}");
        }
    }

    // ---- The record is put back only once nothing listens (D5) ----

    #[test]
    fn the_record_is_put_back_only_after_a_stop_succeeded_or_nothing_explicitly_answers() {
        let refused = |value: Refused| Err(value);
        // A stop that succeeded settles it, whatever a second question would say.
        for answered in [
            Ok(true),
            Ok(false),
            Err(Refused::Unavailable),
            Err(Refused::InProgress),
        ] {
            assert!(settles_nothing_listens(&Ok(()), answered), "{answered:?}");
        }
        // A stop that did not succeed is settled ONLY by "nothing is running".
        assert!(settles_nothing_listens(
            &refused(Refused::Unavailable),
            Ok(false)
        ));
        assert!(settles_nothing_listens(
            &refused(Refused::InProgress),
            Ok(false)
        ));
        // A listener that answers, or a host that could not: never settled. These are
        // the cases the released code swallowed with `let _ = stop(...)`.
        for stopped in [
            refused(Refused::Unavailable),
            refused(Refused::InProgress),
            refused(Refused::Mismatch),
        ] {
            for answered in [
                Ok(true),
                Err(Refused::Unavailable),
                Err(Refused::InProgress),
                Err(Refused::Mismatch),
            ] {
                assert!(
                    !settles_nothing_listens(&stopped, answered),
                    "{stopped:?} / {answered:?}"
                );
            }
        }
    }

    /// A package directory laid out the way the upload script publishes it.
    #[cfg(target_os = "linux")]
    mod package {
        use super::*;
        use sha2::{Digest, Sha256};

        /// The two markers a published package carries, by the names the
        /// upload script writes them; `package::verify` holds them to the
        /// caller's digests.
        const ARTIFACT_MARKER: &str = ".anywhere-artifact-sha256";
        const DEVICE_MARKER: &str = ".anywhere-device-sha256";

        fn private(path: &Path, bytes: &[u8]) {
            use std::os::unix::fs::PermissionsExt;
            std::fs::write(path, bytes).expect("write");
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        }

        /// `<store>/<artifact>/` with both markers, a manifest and an
        /// executable, exactly as the upload script publishes it. Returns the
        /// directory and the executable's REAL digest, which the caller's
        /// `device` digest must equal for the package to be accepted.
        fn package(store: &Path, artifact: &str, contract: &str) -> (PathBuf, String) {
            use std::os::unix::fs::PermissionsExt;
            let executable = format!("#!/bin/sh\n# fixture executor {artifact}\n").into_bytes();
            let real = crate::http::wire::hex(Sha256::digest(&executable));
            let directory = store.join(artifact);
            std::fs::create_dir_all(directory.join("bin")).expect("mkdir");
            std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))
                .expect("chmod");
            std::fs::set_permissions(
                directory.join("bin"),
                std::fs::Permissions::from_mode(0o700),
            )
            .expect("chmod");
            std::fs::write(directory.join(PACKAGE_EXECUTABLE), &executable)
                .expect("write executable");
            std::fs::set_permissions(
                directory.join(PACKAGE_EXECUTABLE),
                std::fs::Permissions::from_mode(0o700),
            )
            .expect("chmod");
            private(
                &directory.join(ARTIFACT_MARKER),
                format!("{artifact}\n").as_bytes(),
            );
            private(
                &directory.join(DEVICE_MARKER),
                format!("{real}\n").as_bytes(),
            );
            private(
                &directory.join(PACKAGE_MANIFEST),
                serde_json::json!({
                    "schema_version": 1,
                    "platform": "linux",
                    "arch": "x64",
                    "device": { "path": PACKAGE_EXECUTABLE, "version": "0.1.0", "sha256": real },
                    "device_protocol": {
                        "protocol_version": 11,
                        "contract_digest": contract,
                        "local_ipc_version": 2,
                        "local_frame_digest": "8".repeat(64),
                    },
                })
                .to_string()
                .as_bytes(),
            );
            (directory, real)
        }

        /// An isolated store: the `TempDir` that OWNS the tree is returned and
        /// kept alive by the test for as long as the store is used. A clone of
        /// its path is not an owner — the moment the `TempDir` drops it removes
        /// the tree, and everything created under the path goes with it.
        fn scratch() -> (tempfile::TempDir, PathBuf) {
            use std::os::unix::fs::PermissionsExt;
            let base = tempfile::tempdir().expect("isolated store");
            let store = base.path().join("store");
            std::fs::create_dir(&store).expect("mkdir");
            std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o700))
                .expect("chmod");
            (base, store)
        }

        /// `Package` is deliberately not `Debug` (it names a path), so a
        /// refusal is asserted by shape rather than by equality — and the
        /// failure it got instead is named in the message, since a refusal
        /// of the wrong KIND is the thing a test of this module most easily
        /// hides.
        fn refused(result: Result<Package, Failure>) -> bool {
            match result {
                Err(Failure::PackageRejected) => true,
                Err(other) => panic!("refused with {other:?}, not PackageRejected"),
                Ok(_) => panic!("accepted a package that should have been refused"),
            }
        }

        #[test]
        fn a_published_package_is_accepted_with_the_callers_digests() {
            let (_home, store) = scratch();
            let (directory, device) = package(&store, &"a".repeat(64), &"4".repeat(64));
            let verified = verify_package(&store, &"a".repeat(64), &device, &"4".repeat(64))
                .expect("verified");
            let published = directory.join(PACKAGE_EXECUTABLE);
            std::fs::rename(&published, directory.join("previous-image")).expect("rename image");
            std::fs::write(&published, b"replacement image").expect("replace named image");

            let read =
                std::fs::read(verified.executable()).expect("read through the held descriptor");
            assert_eq!(crate::http::wire::hex(Sha256::digest(&read)), device);
            assert_ne!(read, std::fs::read(published).expect("read named image"));
        }

        #[test]
        fn a_verified_elf_can_be_spawned_after_its_name_is_replaced() {
            use std::os::unix::fs::PermissionsExt;

            let (_home, store) = scratch();
            let artifact = "a".repeat(64);
            let contract = "4".repeat(64);
            let (directory, _) = package(&store, &artifact, &contract);
            let published = directory.join(PACKAGE_EXECUTABLE);
            let elf = std::fs::read("/usr/bin/true").expect("fixture ELF");
            assert!(elf.starts_with(b"\x7fELF"));
            std::fs::write(&published, &elf).expect("publish fixture ELF");
            let digest = crate::http::wire::hex(Sha256::digest(&elf));
            private(
                &directory.join(DEVICE_MARKER),
                format!("{digest}\n").as_bytes(),
            );
            let verified = verify_package(&store, &artifact, &digest, &contract).expect("verified");
            let flags =
                rustix::io::fcntl_getfd(&verified.verified.executable).expect("descriptor flags");
            assert!(flags.contains(rustix::io::FdFlags::CLOEXEC));

            std::fs::rename(&published, directory.join("previous-image")).expect("rename image");
            std::fs::copy("/usr/bin/false", &published).expect("replace named ELF");
            std::fs::set_permissions(&published, std::fs::Permissions::from_mode(0o700))
                .expect("make replacement executable");
            let result = std::process::Command::new(verified.executable())
                .env_clear()
                .status()
                .expect("spawn the held ELF with CLOEXEC unchanged");
            assert!(result.success());
        }

        #[test]
        fn the_callers_device_digest_not_the_marker_decides() {
            let (_home, store) = scratch();
            let (_directory, _device) = package(&store, &"a".repeat(64), &"4".repeat(64));
            // The marker agrees with the file; the CALLER does not. The caller wins.
            assert!(refused(verify_package(
                &store,
                &"a".repeat(64),
                &"b".repeat(64),
                &"4".repeat(64)
            )));
        }

        #[test]
        fn an_executable_swapped_after_its_marker_was_written_is_refused() {
            let (_home, store) = scratch();
            let (directory, device) = package(&store, &"a".repeat(64), &"4".repeat(64));
            std::fs::write(
                directory.join(PACKAGE_EXECUTABLE),
                b"#!/bin/sh\n# swapped\n",
            )
            .expect("swap");
            assert!(refused(verify_package(
                &store,
                &"a".repeat(64),
                &device,
                &"4".repeat(64)
            )));
        }

        #[test]
        fn a_manifest_whose_contract_is_not_the_callers_is_refused() {
            let (_home, store) = scratch();
            let (_directory, device) = package(&store, &"a".repeat(64), &"9".repeat(64));
            assert!(refused(verify_package(
                &store,
                &"a".repeat(64),
                &device,
                &"4".repeat(64)
            )));
        }

        #[test]
        fn a_missing_a_linked_or_a_loose_package_is_refused() {
            use std::os::unix::fs::PermissionsExt;
            let (_home, store) = scratch();
            assert!(refused(verify_package(
                &store,
                &"0".repeat(64),
                &"1".repeat(64),
                &"4".repeat(64)
            )));
            let (directory, device) = package(&store, &"a".repeat(64), &"4".repeat(64));
            // A marker readable by the group is not the released private file.
            std::fs::set_permissions(
                directory.join(DEVICE_MARKER),
                std::fs::Permissions::from_mode(0o640),
            )
            .expect("chmod");
            assert!(refused(verify_package(
                &store,
                &"a".repeat(64),
                &device,
                &"4".repeat(64)
            )));
            std::fs::set_permissions(
                directory.join(DEVICE_MARKER),
                std::fs::Permissions::from_mode(0o600),
            )
            .expect("chmod");
            // The package directory itself must be this account's 700.
            std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o750))
                .expect("chmod");
            assert!(refused(verify_package(
                &store,
                &"a".repeat(64),
                &device,
                &"4".repeat(64)
            )));
            std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700))
                .expect("chmod");
            // A link standing where the package directory must be is never followed.
            let elsewhere = tempfile::tempdir().expect("elsewhere");
            let _ = std::fs::remove_dir_all(&directory);
            std::os::unix::fs::symlink(elsewhere.path(), &directory).expect("symlink");
            assert!(refused(verify_package(
                &store,
                &"a".repeat(64),
                &device,
                &"4".repeat(64)
            )));
        }
    }
}
