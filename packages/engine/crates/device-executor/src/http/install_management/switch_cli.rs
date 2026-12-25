//! The systemd upgrade of a Rust HTTPS installation, as ONE management
//! subcommand: `anywhere-device upgrade`.
//!
//! This is the ENTRANCE only. The transaction itself — stop, publish,
//! reload, start, confirm, recover — is [`transaction::switch`], and this
//! module owns none of it. What this module adds is everything that must
//! be decided BEFORE a single unit is stopped, and the one line that
//! reports the result afterwards:
//!
//! 1. **One bounded request on stdin.** A single JSON document, at most
//!    448 KiB, every field known, every unit source, script and profile at
//!    most 64 KiB. The trusted product (over the authenticated SSH channel)
//!    renders the old and the new unit sources and hands them over; nothing
//!    is read from a path the request names.
//! 2. **The lock.** The account's lock on the home and the storage
//!    directory, taken the way `install-manual` takes it, held for the whole
//!    call, and handed to the transaction to re-take.
//! 3. **The installation is the one the request names.** Device, endpoint,
//!    port and root equal the record's; the bearer's digest matches in
//!    constant time; the CA binds by fingerprint. The record's artifact is
//!    then the request's `previous` or its `next`, and which one decides
//!    the path (below); anything else is refused.
//! 4. **It is a systemd installation.** One carrying the `manual-rust`
//!    marker is managed by `manual-start`/`manual-stop`, not by units, and
//!    is refused. One carrying `runtime-control.cjs` is a released Node
//!    installation; moving it onto Rust is its own transaction, with the
//!    released Node unit sources as `previous`, and is refused here.
//! 5. **The packages this call relies on are on disk and are what the
//!    request says**, verified by [`package::verify`] before anything is
//!    stopped or reported — the same check the new unit's `ExecStartPre`
//!    will make, made early so that a broken package is 53 while the old
//!    service is still running. A switch verifies both; a recovery, only
//!    the new one.
//! 6. **The new service unit names the new archive**, exactly, in its
//!    `# AnywhereDeviceArtifact=` marker — the one thing this module reads
//!    from a unit's text, and the one thing it must.
//!
//! Then one of two transactions, and on success one JSON line on stdout:
//! the receipt and nothing else. Every refusal is an exit status alone — no
//! path, host, device, digest or material is ever printed, so a journal or
//! a log line never carries installation material.
//!
//! # Two paths, decided by what the disk already holds
//!
//! * **The record carries `previous`.** The installation has not been
//!   switched. [`transaction::switch`] does the switch.
//! * **The record carries `next`.** A switch has already published the
//!   record — typically one whose SSH reply was lost, so the caller still
//!   believes `previous` is installed and asked again. Repeating the switch
//!   is impossible (the record is no longer `previous`) and would be wrong;
//!   what the caller needs is the receipt it never got. So this path
//!   [`transaction::confirm_completed`]: a read-only proof, under the same
//!   lock, that the deployment on disk IS the request's `next` — units
//!   byte for byte, derived files as rendered, no residue of an unfinished
//!   transaction — and that the Runtime answering is that deployment's,
//!   announcing the request's contract. Nothing is written, started,
//!   stopped or reloaded. The receipt it returns states what is deployed
//!   NOW; it does not and cannot state that this very request was the one
//!   that deployed it, and the caller must not read it as such.
//!
//! # Not an entrance for every kind of change
//!
//! A credential rotation, a Node-to-Rust migration, a manual installation's
//! upgrade: each is refused here with the status the caller already maps,
//! and none is half-done. `derived_files` carries the new `renew.sh`
//! (required: it embeds the executable's digest, so a new package means a
//! new script, and the new unit pins the new script's hash) and,
//! optionally, a new Run profile; the credential digest is never
//! refreshed, because a credential is not what an upgrade changes.

use std::{
    ffi::OsString,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use rustix::fs::{self, AtFlags, Mode, OFlags};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use super::{
    package, record, snapshot,
    systemd_facts::{self, placement},
    transaction,
};

/// The whole request, unit sources included: three old and three new at
/// 64 KiB each, two scripts, and the fields.
const REQUEST_BYTES: u64 = 448 * 1024;
/// One unit source, the renewal script, or the Run profile.
const SOURCE_BYTES: usize = 64 * 1024;
const STORE: &str = ".anywhere-device-runtime";
const MANUAL_MARKER: &str = "manual-rust";
const RELEASED_CONTROL: &str = "runtime-control.cjs";
/// The unit directory of a data-root installation is the account's package
/// store's sibling default; `discover` decides, this only names the
/// package root it is asked about.
const ACCOUNT_STORE: &str = ".local/share/anywhere-device-runtime";
/// The service unit's archive marker, as the renderer writes it.
const ARTIFACT_MARKER: &str = "# AnywhereDeviceArtifact=";

// ---------------------------------------------------------------------------
// The request
// ---------------------------------------------------------------------------

/// One artifact's facts as the trusted product established them: the
/// archive that names the package directory, the executable's own hash,
/// and the three unit sources rendered for it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Artifact {
    artifact_digest: String,
    device_sha256: String,
    service: String,
    renew: String,
    timer: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    device_id: String,
    endpoint_host: String,
    port: u16,
    ca_sha256: String,
    token_sha256: String,
    contract_digest: String,
    previous: Artifact,
    next: Artifact,
    renew_script: String,
    #[serde(default)]
    run_profile: Option<String>,
    #[serde(default)]
    previous_instance: Option<String>,
    #[serde(default)]
    previous_contract: Option<String>,
}

/// The receipt, as the transaction reports it and the caller saves it.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Receipt {
    artifact_digest: String,
    runtime_instance_id: String,
    leaf_sha256: String,
    contract_digest: String,
}

// ---------------------------------------------------------------------------
// The subcommand
// ---------------------------------------------------------------------------

/// `anywhere-device upgrade`: no arguments, one request on stdin.
pub(super) fn upgrade(mut args: impl Iterator<Item = OsString>) -> ExitCode {
    if args.next().is_some() {
        return ExitCode::from(2);
    }
    match upgrade_from(io::stdin().lock(), io::stdout().lock()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(status) => ExitCode::from(status),
    }
}

fn upgrade_from(input: impl Read, mut output: impl Write) -> Result<(), u8> {
    let request = read_request(input)?;
    let scope = LockedStorage::open()?;
    let receipt = switch(&request, &scope)?;
    let mut line = serde_json::to_vec(&receipt).map_err(|_| 44u8)?;
    line.push(b'\n');
    output
        .write_all(&line)
        .and_then(|()| output.flush())
        .map_err(|_| 44u8)
}

/// Read at most `REQUEST_BYTES`, refuse anything larger or not exactly this
/// shape. `2` for every malformed line, as every management subcommand.
fn read_request(input: impl Read) -> Result<Request, u8> {
    let mut bytes = Vec::new();
    input
        .take(REQUEST_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| 2u8)?;
    if bytes.len() as u64 > REQUEST_BYTES {
        return Err(2);
    }
    let request: Request = serde_json::from_slice(&bytes).map_err(|_| 2u8)?;
    let digest = crate::http::wire::digest;
    let artifact = |artifact: &Artifact| {
        digest(&artifact.artifact_digest)
            && digest(&artifact.device_sha256)
            && [&artifact.service, &artifact.renew, &artifact.timer]
                .iter()
                .all(|source| source.len() <= SOURCE_BYTES)
    };
    if !(record::device_id(&request.device_id)
        && record::endpoint_host(&request.endpoint_host)
        && request.port != 0
        && digest(&request.ca_sha256)
        && digest(&request.token_sha256)
        && digest(&request.contract_digest)
        && artifact(&request.previous)
        && artifact(&request.next)
        && request.renew_script.len() <= SOURCE_BYTES
        && request
            .run_profile
            .as_deref()
            .is_none_or(|p| p.len() <= SOURCE_BYTES)
        && request.previous_contract.as_deref().is_none_or(digest)
        && request
            .previous_instance
            .as_deref()
            .is_none_or(crate::http::wire::id))
    {
        return Err(2);
    }
    Ok(request)
}

// ---------------------------------------------------------------------------
// The storage, locked
// ---------------------------------------------------------------------------

/// The data root and its store, opened and locked the way `install-manual`
/// opens and locks them: the same home, the same storage directory, the
/// same exclusive lock, so a manual action and a systemd action on one
/// account never overlap.
struct LockedStorage {
    home: PathBuf,
    root: PathBuf,
    base: PathBuf,
    directory: snapshot::Directory,
    lock: transaction::Lock,
}

impl LockedStorage {
    fn open() -> Result<Self, u8> {
        let root = std::env::var_os("ANYWHERE_DEVICE_DATA_ROOT")
            .map(PathBuf::from)
            .ok_or(65u8)?;
        let home = crate::local_ipc::account_home()
            .and_then(|home| home.canonicalize().ok())
            .ok_or(68u8)?;
        let root = checked_root(&root, &home)?;
        let base = root.join(STORE);
        let lock =
            transaction::Lock::open(&home, Some(&base)).map_err(transaction::Refused::status)?;
        lock.hold(&home, Some(&base), &placement::System)
            .map_err(transaction::Refused::status)?;
        let directory = private_directory_at(rustix::fs::CWD, base.as_os_str())?;
        Ok(Self {
            home,
            root,
            base,
            directory,
            lock,
        })
    }
}

/// The renderer's rule for a data root, as `install-manual` applies it:
/// canonical, absolute, this account's own, outside every reserved tree.
fn checked_root(root: &Path, home: &Path) -> Result<PathBuf, u8> {
    use std::path::Component;
    let account_store = home.join(ACCOUNT_STORE);
    let default_registry = home.join(".config/systemd/user");
    let reserved = [
        account_store.as_path(),
        default_registry.as_path(),
        Path::new("/dev"),
        Path::new("/run"),
        Path::new("/sys"),
        Path::new("/proc"),
    ];
    // Root runs only when the operator's acceptance rides this call; without it the refusal stands.
    if (rustix::process::geteuid().is_root() && !super::root_risk_accepted())
        || !root.is_absolute()
        || root
            .components()
            .any(|c| matches!(c, Component::Normal(name) if name == STORE))
        || reserved
            .iter()
            .any(|p| root.starts_with(p) || p.starts_with(root))
        || root.canonicalize().ok().as_deref() != Some(root)
    {
        return Err(65);
    }
    fs::accessat(
        rustix::fs::CWD,
        root,
        fs::Access::READ_OK | fs::Access::WRITE_OK | fs::Access::EXEC_OK,
        AtFlags::EACCESS,
    )
    .map_err(|_| 65u8)?;
    Ok(root.to_path_buf())
}

fn private_directory_at(
    parent: impl rustix::fd::AsFd,
    path: &std::ffi::OsStr,
) -> Result<snapshot::Directory, u8> {
    let directory = fs::openat(
        parent,
        path,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| 52u8)?;
    snapshot::directory(directory, Mode::from_raw_mode(0o700)).map_err(|_| 52u8)
}

// ---------------------------------------------------------------------------
// Before anything is stopped
// ---------------------------------------------------------------------------

/// Decide everything this entrance decides, then run the transaction.
fn switch(request: &Request, scope: &LockedStorage) -> Result<Receipt, u8> {
    let name = record::layout_name(&request.device_id);
    // It is a systemd installation of this account's: neither manual nor
    // the released Node one. Decided on the directory's own entries.
    let state = private_directory_at(scope.directory.as_fd(), name.as_ref())?;
    require_systemd(&state)?;
    let installation =
        record::Installation::open_at(scope.directory.as_fd(), name.as_ref()).map_err(|_| 46u8)?;
    let record = installation.record();
    if record.device_id != request.device_id
        || record.endpoint_host != request.endpoint_host
        || record.port != i64::from(request.port)
        || record.root != scope.root
    {
        return Err(46);
    }
    // Which of the request's two artifacts the disk holds decides the path.
    let completed = matches!(
        route_of(
            &record.artifact_digest,
            &request.previous.artifact_digest,
            &request.next.artifact_digest,
        )?,
        Route::Recover
    );
    if !bool::from(
        record
            .token_sha256()
            .as_bytes()
            .ct_eq(request.token_sha256.as_bytes()),
    ) {
        return Err(62);
    }
    let ca = installation.ca_pem().map_err(|_| 61u8)?;
    crate::http::active_leaf::upgrade_auth::Anchor::bind(&ca, &request.ca_sha256)
        .map_err(|_| 61u8)?;
    drop(installation);
    // The packages this call relies on, verified by the one shared rule
    // before anything is stopped or reported: both for a switch, the new
    // one alone for a recovery — the old package is no longer what runs,
    // and is not asked about.
    let mut packages = vec![(&request.next.artifact_digest, &request.next.device_sha256)];
    if !completed {
        packages.insert(
            0,
            (
                &request.previous.artifact_digest,
                &request.previous.device_sha256,
            ),
        );
    }
    for (archive, device) in packages {
        package::verify(&package::Package {
            base: &scope.base,
            archive_sha256: archive,
            device_sha256: device,
        })
        .map_err(package::Refused::status)?;
    }
    // The new service unit names the installation's data root and the new
    // archive, exactly, in its two leading lines — the renderer's data-root
    // layout (`rustPersistentUnits`): `# AnywhereDataRoot=<base64(dataRoot)>`
    // then `# AnywhereDeviceArtifact=<archive>`. Nothing else in the unit is
    // read. Required on both paths: a recovery reports a deployment whose
    // units are held to this same marker.
    if !names_root_and_archive(
        &request.next.service,
        &scope.root.to_string_lossy(),
        &request.next.artifact_digest,
    ) {
        return Err(46);
    }
    let transaction = transaction::Input {
        layout: placement::Layout {
            home: scope.home.clone(),
            login_home: None,
            state: scope.base.join(&name),
            unit_directory: unit_directory(&scope.home)?,
            data_root: true,
        },
        base: scope.base.clone(),
        device_id: request.device_id.clone(),
        endpoint_host: request.endpoint_host.clone(),
        port: i64::from(request.port),
        previous_artifact_digest: request.previous.artifact_digest.clone(),
        artifact_digest: request.next.artifact_digest.clone(),
        derived_files: transaction::DerivedFiles {
            renew_script: Some(request.renew_script.clone().into_bytes()),
            run_profile: request
                .run_profile
                .as_deref()
                .map(|profile| profile.as_bytes().to_vec()),
            refresh_credential: false,
        },
        contract_digest: request.contract_digest.clone(),
        token_sha256: request.token_sha256.clone(),
        ca_sha256: request.ca_sha256.clone(),
        previous_sources: systemd_facts::placement::Sources {
            service: request.previous.service.clone().into_bytes(),
            renew: request.previous.renew.clone().into_bytes(),
            timer: request.previous.timer.clone().into_bytes(),
        },
        next_sources: systemd_facts::placement::Sources {
            service: request.next.service.clone().into_bytes(),
            renew: request.next.renew.clone().into_bytes(),
            timer: request.next.timer.clone().into_bytes(),
        },
        previous_instance: request.previous_instance.clone(),
        previous_contract: request.previous_contract.clone(),
    };
    let host = systemd_facts::placement::Host {
        runner: &systemd_facts::show::Registry,
        account: &placement::System,
        uid: rustix::process::geteuid().as_raw(),
    };
    // A switch changes the installation; a recovery only PROVES what is
    // already there and reports it. The receipt has one shape either way:
    // it states what is deployed now, never that this request was the one
    // that deployed it.
    let receipt = if completed {
        transaction::confirm_completed(&host, &scope.lock, &transaction)
    } else {
        transaction::switch(&host, &scope.lock, &transaction)
    };
    receipt
        .map(|receipt| Receipt {
            artifact_digest: receipt.artifact_digest,
            runtime_instance_id: receipt.runtime_instance_id,
            leaf_sha256: receipt.leaf_sha256,
            contract_digest: receipt.contract_digest,
        })
        .map_err(transaction::Refused::status)
}

/// Which transaction a request gets, decided by the artifact the record
/// on disk names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    /// The record names the request's `previous`: the installation has not
    /// been switched, and this call switches it.
    Switch,
    /// The record names the request's `next`: a switch already published
    /// the record — this call may only PROVE that it completed, never
    /// repeat it.
    Recover,
}

/// The previous one: switch. The next one: recover. Anything else is not
/// this request's installation. The request's own two artifacts must
/// differ, whatever the disk says: a request whose previous IS its next
/// describes no change, and a record agreeing with both would be read two
/// ways at once.
fn route_of(installed: &str, previous: &str, next: &str) -> Result<Route, u8> {
    if previous == next {
        return Err(46);
    }
    match installed {
        artifact if artifact == previous => Ok(Route::Switch),
        artifact if artifact == next => Ok(Route::Recover),
        _ => Err(46),
    }
}

/// The state directory carries neither the manual marker nor the released
/// control program. Either means a different kind of installation, managed
/// by a different path.
fn require_systemd(state: &snapshot::Directory) -> Result<(), u8> {
    for name in [MANUAL_MARKER, RELEASED_CONTROL] {
        match fs::statat(state.as_fd(), name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => return Err(46),
            Err(rustix::io::Errno::NOENT) => {}
            Err(_) => return Err(52),
        }
    }
    Ok(())
}

/// The service unit's two leading lines under a data root, exactly as the
/// renderer writes them (`rustPersistentUnits` for a data-root placement):
///
/// ```text
/// # AnywhereDataRoot=<base64(dataRoot)>
/// # AnywhereDeviceArtifact=<archive>
/// ```
///
/// The data-root line is held to the released `registeredRoot` rule: the
/// standard base64 of the root, with padding, decoding back to the same
/// text — so a root that only looks like this one is not admitted. The
/// archive line must be exact: no trailing space, no other digest. Only
/// the service unit carries these lines; the companions are not asked.
fn names_root_and_archive(service: &str, root: &str, archive: &str) -> bool {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let mut lines = service.lines();
    let Some(first) = lines.next() else {
        return false;
    };
    let Some(second) = lines.next() else {
        return false;
    };
    let expected_root = format!("# AnywhereDataRoot={}", STANDARD.encode(root.as_bytes()));
    first == expected_root && second == format!("{ARTIFACT_MARKER}{archive}")
}

/// Where the running user manager loads this account's units from. The
/// registry's own answer; nothing is created.
fn unit_directory(home: &Path) -> Result<PathBuf, u8> {
    super::super::ssh_systemd_registry::discover(home, &home.join(ACCOUNT_STORE)).map_err(|_| 52u8)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The shape of the request: unknown members, over-sized sources and
    /// non-digests are `2`; a well-formed one is admitted.
    #[test]
    fn the_request_is_one_bounded_well_formed_document() {
        let unit = |marker: &str| format!("[Unit]\nDescription=x\n{marker}\n");
        let well_formed = serde_json::json!({
            "deviceId": "fixture.1",
            "endpointHost": "device.https.test",
            "port": 18443,
            "caSha256": "ab".repeat(32),
            "tokenSha256": "cd".repeat(32),
            "contractDigest": "ef".repeat(32),
            "previous": { "artifactDigest": "11".repeat(32), "deviceSha256": "22".repeat(32),
                "service": unit(""), "renew": unit(""), "timer": unit("") },
            "next": { "artifactDigest": "33".repeat(32), "deviceSha256": "44".repeat(32),
                "service": unit(""), "renew": unit(""), "timer": unit("") },
            "renewScript": "#!/bin/sh\ntrue\n",
            "previousInstance": null,
            "previousContract": null,
        });
        let encoded = serde_json::to_vec(&well_formed).expect("serializes");
        assert!(read_request(encoded.as_slice()).is_ok(), "well-formed");
        let mut extra = well_formed.clone();
        extra["token"] = "dc1_leak".into();
        assert_eq!(
            read_request(serde_json::to_vec(&extra).unwrap().as_slice()).err(),
            Some(2),
            "the bearer itself is not an input"
        );
        let mut missing = well_formed.clone();
        missing.as_object_mut().unwrap().remove("renewScript");
        assert_eq!(
            read_request(serde_json::to_vec(&missing).unwrap().as_slice()).err(),
            Some(2),
            "the renewal script is required"
        );
        let mut oversized = well_formed.clone();
        oversized["next"]["service"] = "x".repeat(SOURCE_BYTES + 1).into();
        assert_eq!(
            read_request(serde_json::to_vec(&oversized).unwrap().as_slice()).err(),
            Some(2),
            "one unit source is bounded"
        );
        let mut same = well_formed;
        same["next"]["artifactDigest"] = "11".repeat(32).into();
        // Shape alone admits it; that the two artifacts are the same is
        // the route's to refuse, once the disk has been read.
        assert!(read_request(serde_json::to_vec(&same).unwrap().as_slice()).is_ok());
        let past = vec![b' '; REQUEST_BYTES as usize + 1];
        assert_eq!(read_request(past.as_slice()).err(), Some(2));
        // The subcommand takes no arguments, and the receipt is four public
        // facts in one line, the same on both routes.
        assert_eq!(
            upgrade(std::iter::once(OsString::from("--state"))),
            ExitCode::from(2)
        );
        let receipt = Receipt {
            artifact_digest: "ab".repeat(32),
            runtime_instance_id: "run-1".into(),
            leaf_sha256: "cd".repeat(32),
            contract_digest: "ef".repeat(32),
        };
        assert_eq!(
            serde_json::to_string(&receipt).expect("serializes"),
            format!(
                "{{\"artifactDigest\":\"{}\",\"runtimeInstanceId\":\"run-1\",\"leafSha256\":\"{}\",\"contractDigest\":\"{}\"}}",
                "ab".repeat(32),
                "cd".repeat(32),
                "ef".repeat(32)
            )
        );
    }

    /// The budget, at its edges. Every piece alone may fill its 64 KiB; the
    /// whole document may not fill more than 448 KiB. Six unit sources and
    /// the script come to exactly the budget; a Run profile on top of that
    /// is over it, and is refused — each piece within its own bound, the
    /// document past its.
    #[test]
    fn the_budget_is_held_at_its_edges() {
        let source = "u".repeat(SOURCE_BYTES);
        // Six unit sources at their bound and a script of `script` bytes,
        // with an optional Run profile.
        let request = |script: usize, profile: Option<&str>| {
            let mut value = serde_json::json!({
                "deviceId": "fixture.1",
                "endpointHost": "device.https.test",
                "port": 18443,
                "caSha256": "ab".repeat(32),
                "tokenSha256": "cd".repeat(32),
                "contractDigest": "ef".repeat(32),
                "previous": { "artifactDigest": "11".repeat(32), "deviceSha256": "22".repeat(32),
                    "service": source, "renew": source, "timer": source },
                "next": { "artifactDigest": "33".repeat(32), "deviceSha256": "44".repeat(32),
                    "service": source, "renew": source, "timer": source },
                "renewScript": "r".repeat(script),
            });
            if let Some(profile) = profile {
                value["runProfile"] = profile.into();
            }
            serde_json::to_vec(&value).unwrap()
        };
        // Seven pieces each at its own 64 KiB bound come to EXACTLY the
        // budget in raw bytes — and JSON's own 756 bytes push the document
        // past it. Every piece within its bound, the document over: refused.
        let seven = request(SOURCE_BYTES, None);
        assert_eq!(
            seven.len(),
            REQUEST_BYTES as usize + 756,
            "seven bounded pieces are past the budget by JSON's own bytes"
        );
        assert_eq!(read_request(seven.as_slice()).err(), Some(2));
        // The script shortened by exactly JSON's bytes: the document is
        // exactly the budget, and exactly the budget is admitted.
        let at_budget = request(SOURCE_BYTES - 756, None);
        assert_eq!(at_budget.len(), REQUEST_BYTES as usize);
        assert!(read_request(at_budget.as_slice()).is_ok());
        // A Run profile on top must fit in the bytes the document has left;
        // here there are none, so even one byte of profile is over.
        let one_over = request(SOURCE_BYTES - 756, Some("p"));
        let overhead = one_over.len() - REQUEST_BYTES as usize - 1;
        assert!(overhead >= 1, "the profile's key and quotes count too");
        assert_eq!(read_request(one_over.as_slice()).err(), Some(2));
        // Make room for the profile by shortening the script by exactly the
        // profile's bytes and its key: at the budget, admitted; one more
        // byte of profile, over.
        let profile_room = overhead + 1;
        let fits = request(SOURCE_BYTES - 756 - profile_room, Some("p"));
        assert_eq!(fits.len(), REQUEST_BYTES as usize);
        assert!(read_request(fits.as_slice()).is_ok());
        let over = request(SOURCE_BYTES - 756 - profile_room, Some(&"p".repeat(2)));
        assert_eq!(over.len(), REQUEST_BYTES as usize + 1);
        assert_eq!(read_request(over.as_slice()).err(), Some(2));
    }

    /// The two things read from a unit's text: the data-root line and the
    /// archive line, exact, as the first two lines and nowhere else.
    #[test]
    fn the_service_unit_must_name_the_root_and_the_new_archive_exactly() {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        let root = "/srv/devices";
        let root_line = format!("# AnywhereDataRoot={}", STANDARD.encode(root.as_bytes()));
        let archive = "33".repeat(32);
        let other = "44".repeat(32);
        let unit =
            |first: &str, second: &str| format!("{first}\n{second}\n[Unit]\nDescription=x\n");
        assert!(names_root_and_archive(
            &unit(&root_line, &format!("# AnywhereDeviceArtifact={archive}")),
            root,
            &archive
        ));
        // Another archive, a stray space, another root: refused.
        assert!(!names_root_and_archive(
            &unit(&root_line, &format!("# AnywhereDeviceArtifact={other}")),
            root,
            &archive
        ));
        assert!(!names_root_and_archive(
            &unit(&root_line, &format!("# AnywhereDeviceArtifact={archive} ")),
            root,
            &archive
        ));
        assert!(!names_root_and_archive(
            &unit(&root_line, &format!("# AnywhereDeviceArtifact={archive}")),
            "/srv/other",
            &archive
        ));
        // A root whose base64 is not the canonical spelling of this root.
        let padded = format!(
            "# AnywhereDataRoot={}",
            STANDARD.encode("/srv/devicesx".as_bytes())
        );
        assert!(!names_root_and_archive(
            &unit(&padded, &format!("# AnywhereDeviceArtifact={archive}")),
            root,
            &archive
        ));
        // The lines in the other order, or past the head, are not a marker.
        assert!(!names_root_and_archive(
            &unit(&format!("# AnywhereDeviceArtifact={archive}"), &root_line),
            root,
            &archive
        ));
        assert!(!names_root_and_archive(
            &format!("[Unit]\n{root_line}\n# AnywhereDeviceArtifact={archive}\n"),
            root,
            &archive
        ));
        // No lines at all.
        assert!(!names_root_and_archive("", root, &archive));
        assert!(!names_root_and_archive(&root_line, root, &archive));
    }

    /// Which transaction a request gets is decided by the artifact the
    /// record names, and by nothing else: the previous one switches, the
    /// next one recovers, a third one is refused, and a request whose two
    /// artifacts are the same describes no change and is refused whatever
    /// the disk says.
    #[test]
    fn the_artifact_on_disk_decides_between_switch_and_recovery() {
        let (previous, next, other) = ("11".repeat(32), "33".repeat(32), "44".repeat(32));
        assert_eq!(route_of(&previous, &previous, &next), Ok(Route::Switch));
        assert_eq!(route_of(&next, &previous, &next), Ok(Route::Recover));
        assert_eq!(route_of(&other, &previous, &next), Err(46));
        // The same artifact twice: no change is described, so no route.
        assert_eq!(route_of(&previous, &previous, &previous), Err(46));
        assert_eq!(route_of(&other, &previous, &previous), Err(46));
    }

    /// Neither a manual installation nor a released Node one is upgraded
    /// by this entrance; a systemd one is.
    #[test]
    fn a_manual_or_released_installation_is_refused_before_anything_is_read() {
        use std::os::unix::fs::PermissionsExt;

        fn state(name: &str) -> (tempfile::TempDir, snapshot::Directory) {
            let temp = tempfile::Builder::new()
                .prefix("device-upgrade-")
                .tempdir()
                .expect("tempdir");
            let path = temp.path().join(name);
            std::fs::create_dir_all(&path).expect("state");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).expect("mode");
            let opened = fs::openat(
                rustix::fs::CWD,
                &path,
                OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .expect("open");
            let directory = snapshot::directory(opened, Mode::from_raw_mode(0o700)).expect("own");
            (temp, directory)
        }
        let (temp, directory) = state("anywhere-device-systemd");
        assert_eq!(require_systemd(&directory), Ok(()));
        std::fs::write(temp.path().join("anywhere-device-systemd/manual-rust"), "1\n")
            .expect("marker");
        assert_eq!(require_systemd(&directory), Err(46), "manual");
        std::fs::remove_file(temp.path().join("anywhere-device-systemd/manual-rust")).expect("remove");
        std::fs::write(
            temp.path().join("anywhere-device-systemd/runtime-control.cjs"),
            "released",
        )
        .expect("control");
        assert_eq!(require_systemd(&directory), Err(46), "released Node");
    }
}
