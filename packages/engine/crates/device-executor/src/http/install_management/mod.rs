//! Linux installation management, for a host that runs no Node.
//!
//! `dispatch` routes seven subcommands:
//!
//! * **`record`**: the reader of a released installation's identity record.
//!   A caller can learn what is installed with `anywhere-device record
//!   --state <dir>` and nothing on the host changes.
//! * **`confirm-run`**: the upgrade transaction's confirmation step, taken
//!   alone. Against the RUNNING listener of a released installation it makes
//!   one authenticated `capabilities` call — reusing
//!   `active_leaf::upgrade_auth` — and prints the `Runtime` proof a
//!   transaction needs before it declares the result. It consumes the
//!   installation's bearer from its record, never shows it, and changes
//!   nothing: no unit is started, stopped or reloaded, no file is written.
//! * **`install-manual` / `manual-start` / `manual-stop` / `manual-upgrade`**:
//!   the manual mode (`manual_install`, `manual_upgrade`,
//!   `manual_process`) — create a state directory, then start, stop and
//!   upgrade the listener started by hand.
//! * **`upgrade`**: the in-place switch transaction (`switch_cli`,
//!   `transaction`, `snapshot`, `systemd_facts`, `install_materials`).
//!
//! `record` and `confirm-run` are the only read-only routes; the rest change
//! host state and are compared to the released program step by step in their
//! own modules.
//!
//! Linux only: a persistent HTTPS installation exists only on Linux x64
//! glibc, and the management subcommands are compiled nowhere else.

pub(crate) mod record;
// The file backup and rollback of the upgrade transaction, taken alone:
// save what is about to be replaced, publish atomically, restore only what
// it published itself, and keep the backup when it cannot. No subcommand of
// its own and nothing wired to a caller yet; registered here so it compiles
// under the same Linux-only gate as the rest of this module.
pub(crate) mod snapshot;
// The `systemctl show` decoder and unit-state rules of the released
// management program, reduced to what bytes alone decide. Pure `std`, no
// subcommand of its own; registered here so it compiles under the same
// Linux-only gate as the rest of this module.
pub(crate) mod systemd_facts;
pub(crate) mod transaction;
pub(crate) mod install_materials;
// The process half of the manual mode: start and stop the manually started
// HTTPS listener through a commit pipe and an owner-private control socket.
// Two `pub(super)` functions for the management subcommand that will own
// the lock and the request; no subcommand of its own here.
pub(crate) mod manual_process;
mod manual_install;
mod manual_upgrade;
pub(crate) mod package;
mod switch_cli;

#[cfg(test)]
mod confirm_tests;
#[cfg(test)]
mod tests;

use self::record::{IdentityRecord, RecordError};
use std::{
    ffi::OsString,
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
};

use crate::http::active_leaf::upgrade_auth;

/// The released management vocabulary: 46 is a record, unit or identity that
/// does not match. A caller already maps it.
const REFUSED: u8 = 46;
/// The released `authenticateUpgradeRuntime` failure: the Runtime did not
/// prove it is the one the transaction is about to declare.
const UNPROVEN: u8 = 60;
/// The argument is not a usable state directory.
const ARGUMENTS: u8 = 2;

const USAGE: &str = "anywhere-device record --state DIR";
const CONFIRM_USAGE: &str = "anywhere-device confirm-run --state DIR --device-id ID --ca-sha256 SHA256 \
(--expect-leaf-sha256 SHA256 | --disk-leaf) --contract-digest SHA256 [--previous-instance ID]";

/// Route one management subcommand by its name, or refuse with the usage
/// line. Each subcommand owns the rest of its arguments and its own exit
/// statuses; nothing here interprets a value.
pub fn dispatch(subcommand: Option<OsString>, args: impl Iterator<Item = OsString>) -> ExitCode {
    match subcommand.as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("record") => record(args),
        Some("confirm-run") => confirm_run(args),
        Some("install-manual") => manual_install::install(args),
        Some("manual-start") => manual_install::manage(args, true),
        Some("manual-stop") => manual_install::manage(args, false),
        Some("manual-upgrade") => manual_upgrade::upgrade(args),
        Some("upgrade") => switch_cli::upgrade(args),
        _ => usage(),
    }
}

/// The usage line names no path or material; it is the one thing an
/// argument refusal is allowed to say.
fn usage() -> ExitCode {
    let _ = io::stderr()
        .write_all(USAGE.as_bytes())
        .and_then(|()| io::stderr().write_all(b"\n"));
    ExitCode::from(ARGUMENTS)
}

/// Print one record's facts and exit, or refuse with a fixed status.
///
/// Exactly one line on stdout on success, nothing on any refusal: no path,
/// device id, host or digest is echoed, so a journal or a log line never
/// carries installation material. The bearer is never printed; its SHA-256
/// is, because that is the form the listener consumes.
fn record(mut args: impl Iterator<Item = OsString>) -> ExitCode {
    let Some(state) = state_argument(&mut args) else {
        return usage();
    };
    match record::read(&state) {
        Ok(record) => print(&record),
        Err(RecordError::Unreadable | RecordError::Invalid) => ExitCode::from(REFUSED),
    }
}

/// `--state DIR`, and nothing else. The directory must be absolute: the
/// record's own name check resolves nothing, so a relative path could read a
/// directory other than the one named.
fn state_argument(args: &mut impl Iterator<Item = OsString>) -> Option<PathBuf> {
    if args.next()?.to_str()? != "--state" {
        return None;
    }
    let state = PathBuf::from(args.next()?);
    args.next()
        .is_none()
        .then_some(state)
        .filter(|state| state.is_absolute())
}

fn print(record: &IdentityRecord) -> ExitCode {
    let mut stdout = io::stdout().lock();
    let mut line = serde_json::to_vec(&record.facts()).expect("a record's facts serialize");
    line.push(b'\n');
    // stdout is written once and closed by the caller; a write that fails
    // leaves the outcome unreported rather than half-reported.
    if stdout
        .write_all(&line)
        .and_then(|()| stdout.flush())
        .is_err()
    {
        return ExitCode::from(REFUSED);
    }
    ExitCode::SUCCESS
}

// ---------------------------------------------------------------------------
// confirm-run
// ---------------------------------------------------------------------------

/// The identity the caller already trusts and the leaf the listener must serve.
#[derive(PartialEq, Eq)]
struct Confirmation {
    state: PathBuf,
    device_id: String,
    ca_sha256: String,
    leaf: ExpectedLeaf,
    contract_digest: String,
    previous_instance: Option<String>,
}

#[derive(PartialEq, Eq)]
enum ExpectedLeaf {
    Digest(String),
    InstalledBundle,
}

impl Confirmation {
    /// Parse and validate every argument before opening the installation.
    fn parse(args: &mut impl Iterator<Item = OsString>) -> Option<Self> {
        let mut fields: [Option<OsString>; 6] = Default::default();
        let mut disk_leaf = false;
        while let Some(flag) = args.next() {
            let slot = match flag.to_str()? {
                "--state" => &mut fields[0],
                "--device-id" => &mut fields[1],
                "--ca-sha256" => &mut fields[2],
                "--expect-leaf-sha256" => &mut fields[3],
                "--contract-digest" => &mut fields[4],
                "--previous-instance" => &mut fields[5],
                "--disk-leaf" if !disk_leaf => {
                    disk_leaf = true;
                    continue;
                }
                _ => return None,
            };
            if slot.is_some() {
                return None;
            }
            *slot = Some(args.next()?);
        }
        let [state, device_id, ca_sha256, leaf_sha256, contract_digest, previous] = fields;
        let state = PathBuf::from(state?);
        if !state.is_absolute() {
            return None;
        }
        // Device ID is compared byte-for-byte against the validated record.
        let device_id = device_id?.into_string().ok()?;
        let ca_sha256 = ca_sha256?.into_string().ok()?;
        let leaf = match (disk_leaf, leaf_sha256) {
            (true, None) => ExpectedLeaf::InstalledBundle,
            (false, Some(digest)) => {
                let digest = digest.into_string().ok()?;
                if !super::wire::digest(&digest) {
                    return None;
                }
                ExpectedLeaf::Digest(digest)
            }
            _ => return None,
        };
        let contract_digest = contract_digest?.into_string().ok()?;
        let previous_instance = previous.map(OsString::into_string).transpose().ok()?;
        if !super::wire::digest(&ca_sha256)
            || !super::wire::digest(&contract_digest)
            || previous_instance.as_deref().is_some_and(|id| !super::wire::id(id))
        {
            return None;
        }
        Some(Self {
            state,
            device_id,
            ca_sha256,
            leaf,
            contract_digest,
            previous_instance,
        })
    }
}

/// Confirm the RUNNING Runtime of a released installation and print its
/// proof, or refuse with a fixed status.
///
/// The order is the safety argument, and it is fixed:
///
/// 1. The caller's five expectations are validated; nothing is read yet.
/// 2. The installation is opened: the state directory is verified on its
///    descriptor (`0700`, this account), the record through it (`0600`).
///    The caller's device ID must equal the record's — the caller names the
///    installation, the record confirms it, never the other way round.
/// 3. `ca.pem` is read through that SAME verified descriptor under the
///    released owner-private rule, and bound: it must hold exactly one
///    certificate whose DER hashes to the caller's CA fingerprint, and that
///    one DER is the only root the handshake will trust.
/// 4. The address comes from the record (loopback, its port); the name is
///    the record's `endpointHost`. Then `upgrade_auth::authenticate` proves
///    the exact leaf from the handshake BEFORE the bearer leaves the process,
///    and checks the receipt against device, contract and `kind: "run"`.
///
/// Exit `0` with one JSON line (the proof, public facts only); `46` when the
/// record, the CA or the device ID is not what the caller said; `60` when the
/// running Runtime did not prove itself; `2` for a malformed line. Every
/// refusal but the usage line prints one fixed line that names no path, host
/// or digest, and nothing is ever written to the host.
fn confirm_run(mut args: impl Iterator<Item = OsString>) -> ExitCode {
    let Some(expectation) = Confirmation::parse(&mut args) else {
        let _ = io::stderr()
            .write_all(CONFIRM_USAGE.as_bytes())
            .and_then(|()| io::stderr().write_all(b"\n"));
        return ExitCode::from(ARGUMENTS);
    };
    match confirm(&expectation) {
        Ok(proof) => report(&proof),
        Err(ConfirmationError::Installation) => ExitCode::from(REFUSED),
        Err(ConfirmationError::Runtime) => ExitCode::from(UNPROVEN),
    }
}

#[derive(Debug)]
enum ConfirmationError {
    Installation,
    Runtime,
}

/// Read the current bundle for each attempt so a startup renewal can publish a new leaf.
fn confirm(expectation: &Confirmation) -> Result<upgrade_auth::Proof, ConfirmationError> {
    let installation = record::Installation::open(&expectation.state)
        .map_err(|_| ConfirmationError::Installation)?;
    let target = bind(&installation, expectation).map_err(|_| ConfirmationError::Installation)?;
    let bearer = installation
        .into_bearer()
        .map_err(|_| ConfirmationError::Installation)?;
    upgrade_auth::authenticate_blocking(&target, bearer).map_err(|_| ConfirmationError::Runtime)
}

/// Hold the installation to the caller's expectations: the device ID must
/// equal the record's, the CA must be the one the caller trusts by
/// fingerprint and the only root, and the address must be the record's own
/// loopback. On success the target is complete and no file is read again.
fn bind(
    installation: &record::Installation,
    expectation: &Confirmation,
) -> Result<upgrade_auth::Target, ()> {
    let record = installation.record();
    if record.device_id != expectation.device_id {
        return Err(());
    }
    let pem = installation.ca_pem().map_err(|_| ())?;
    let anchor = upgrade_auth::Anchor::bind(&pem, &expectation.ca_sha256).map_err(|_| ())?;
    let leaf = match &expectation.leaf {
        ExpectedLeaf::Digest(digest) => digest.clone(),
        ExpectedLeaf::InstalledBundle => installation.leaf_sha256().map_err(|_| ())?,
    };
    let address = record.loopback().ok_or(())?;
    let target = upgrade_auth::Target::anchored(
        address,
        anchor,
        &record.endpoint_host,
        &record.device_id,
        &leaf,
        &expectation.contract_digest,
    )
    .map_err(|_| ())?;
    match &expectation.previous_instance {
        Some(previous) => target.after_instance(previous.clone()).map_err(|_| ()),
        None => Ok(target),
    }
}

/// One JSON line on stdout: the proof and nothing else. Public facts only —
/// the leaf that served, the device, the instance, the contract, `kind`, the
/// request id and its fingerprint. No credential exists in a `Proof`.
fn report(proof: &upgrade_auth::Proof) -> ExitCode {
    let line = serde_json::to_vec(proof).expect("a proof serializes");
    let mut stdout = io::stdout().lock();
    if stdout
        .write_all(&line)
        .and_then(|()| stdout.write_all(b"\n"))
        .and_then(|()| stdout.flush())
        .is_err()
    {
        return ExitCode::from(UNPROVEN);
    }
    ExitCode::SUCCESS
}

pub(super) use super::root_risk::root_risk_accepted;
