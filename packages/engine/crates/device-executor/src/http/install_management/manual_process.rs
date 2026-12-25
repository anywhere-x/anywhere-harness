//! Start and stop the SSH-managed, MANUALLY started HTTPS Device, for a host
//! that runs no Node and has no systemd between the account and the listener.
//!
//! This is the Rust form of the released manual mode's process half
//! (`ssh-device-manual-process.ts`): `startManualRuntime` and
//! `stopManualRuntime`, behind the same safety argument and with the same
//! outcomes, for a Rust listener. It is NOT an entrance: the HTTPS
//! management subcommand that calls [`start`] and [`stop`] holds the
//! account's lock, has already read the request, and has already checked
//! that the installation is the saved one ([`Target`]). Nothing here speaks
//! SSH, takes a lock, runs `systemctl` or touches a unit.
//!
//! # The order is the safety argument
//!
//! **Start**
//!
//! 1. The installation is opened the way every management action opens it
//!    (`record::Installation::open`: `0700` directory, `0600` record, both on
//!    their descriptors), and is a manual one (`manual-rust` marker).
//! 2. It is held to the caller's [`Target`]: device, endpoint and port
//!    equal; the bearer's digest equals the caller's in constant time; the
//!    CA binds by the caller's fingerprint. All BEFORE any process exists.
//! 3. The control socket decides what to do. Absent: start. A listener that
//!    is already `running` AND proves itself over HTTPS: return its proof,
//!    start nothing (idempotent). `starting`: another starter holds it
//!    (`InProgress`). A dead socket: cleared by its inode, then start.
//! 4. The listener is spawned as this very executable: its own process
//!    group, an empty environment plus the two hook names, null stderr, and
//!    two pipes — stdout for its readiness line, stdin for the commit byte.
//!    **No token, digest or key is on its command line or in its
//!    environment**: the listener reads its own material from the files the
//!    installation already holds, exactly as a systemd unit would.
//! 5. The listener is proved over HTTPS — `upgrade_auth::authenticate`, the
//!    one probe `confirm-run` runs — against the disk leaf and this build's
//!    contract. Only then is the start committed, with one byte on stdin.
//! 6. The committed listener reports `running` on the control socket. A
//!    start that fails anywhere before commit drops the pipe: the listener
//!    sees EOF and takes itself down through its graceful shutdown. A start
//!    that fails after commit stops what it committed, by [`stop`].
//!
//! **Stop**
//!
//! 1. The installation is opened and held to the caller's [`Target`] the
//!    same way. A stop may only touch an installation the caller owns.
//! 2. The control socket is asked for its status and its proof is checked:
//!    the peer proves it holds the installation's credential before it is
//!    told anything. **No PID is ever looked at**: the listener is reached
//!    only through the socket inside its own `0700` state directory, and it
//!    ends by its own graceful shutdown.
//! 3. A dead socket is cleared by its inode; a missing one means there is
//!    nothing to stop. Both are a successful, idempotent stop.
//!
//! # Nothing is killed by number
//!
//! The one `kill` in this module is the fallback for a listener THIS call
//! spawned and lost — the `Child` the operating system handed back, never a
//! PID read from a file — and only after it has had its whole commit window
//! to take itself down. A running, committed listener is never signalled
//! from here: [`stop`] asks it, and it ends itself.

use std::{
    io::{self, BufRead, BufReader, Read, Write},
    net::SocketAddr,
    os::unix::{net::UnixStream, process::CommandExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use subtle::ConstantTimeEq;

use super::{record, snapshot::Directory};
use crate::{
    http::{
        active_leaf::upgrade_auth,
        credentials::released_private_file_at,
        manual::{self, ProofKey, StatusReply},
    },
    local_ipc::LocalDevice,
};

/// 46: the record, marker, CA or credential is not what the caller said.
pub(super) const MISMATCH: u8 = 46;
/// 44: the host could not start or stop the listener, or it did not answer
/// in time.
pub(super) const UNAVAILABLE: u8 = 44;
/// 47: the HTTPS port is held by someone else.
pub(super) const PORT_IN_USE: u8 = 47;
/// 48: another starter, or a live listener, holds the installation.
pub(super) const IN_PROGRESS: u8 = 48;
/// 60: a listener answered and did not prove itself.
pub(super) const UNPROVEN: u8 = 60;

/// The released `manualStartTimeout`, and the listener's own commit window.
const START_LIMIT: Duration = Duration::from_secs(40);
/// The released `manualStopTimeout`.
const STOP_LIMIT: Duration = Duration::from_secs(40);
/// The released poll interval of the start loop.
const POLL: Duration = Duration::from_millis(125);
/// How long a failed start waits for the listener it spawned to take itself
/// down before it is killed — the released `finally` race.
const EXIT_LIMIT: Duration = Duration::from_secs(5);
/// The control socket's name, as the listener binds it.
const SOCKET: &str = manual::NAME;
/// The manual installation's marker: a Rust installation started by hand,
/// written by `install_materials` and read under the owner-private rule.
const MANUAL_MARKER: &str = "manual-rust";
const MANUAL_MARKER_BYTES: &[u8] = b"1\n";
/// The files the listener loads itself from, by the names the installation
/// wrote them.
const CREDENTIAL: &str = "credential.sha256";
const BUNDLE: &str = "tls.pem";
const RUN_PROFILE: &str = "run-profile.json";
/// The one byte the listener takes as its commit.
const COMMIT: u8 = manual::COMMITTED;
/// The released reader's bound on every private file.
const PRIVATE_LIMIT: u64 = 64 * 1024;

/// Every way the starter refuses, as one fixed status the caller already
/// maps. No variant carries data: a caller learns why, never what was found
/// or where, so nothing it prints can carry installation material.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Refused {
    /// 46: the installation, marker, CA or credential is not the caller's.
    Mismatch,
    /// 44: the host could not do it — no executable, a listener that did not
    /// come up in time, a socket that could not be cleared.
    Unavailable,
    /// 47: the HTTPS port is held by someone else.
    PortInUse,
    /// 48: another starter holds the installation, or a listener is still
    /// `starting`.
    InProgress,
    /// 60: a listener answered over HTTPS and did not prove itself.
    Unproven,
}

impl Refused {
    /// The released status a caller already maps.
    pub(super) fn status(self) -> u8 {
        match self {
            Self::Mismatch => MISMATCH,
            Self::Unavailable => UNAVAILABLE,
            Self::PortInUse => PORT_IN_USE,
            Self::InProgress => IN_PROGRESS,
            Self::Unproven => UNPROVEN,
        }
    }
}

/// What the caller already trusts about the installation: every field a fact
/// the caller established before it came here. [`start`] and [`stop`] only
/// COMPARE against it; nothing is adopted from it.
///
/// The contract digest is not here: it is this build's own, taken from the
/// listener's own manifest, so a caller can never ask for a Runtime that is
/// not the one about to be declared.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Target {
    /// Must equal the record's `deviceId`.
    pub(super) device_id: String,
    /// Must equal the record's `endpointHost`.
    pub(super) endpoint_host: String,
    /// Must equal the record's `port`.
    pub(super) port: i64,
    /// The SHA-256 of the CA's DER the caller trusts, 64 lower-case hex.
    pub(super) ca_sha256: String,
    /// The SHA-256 of the bearer the caller saved, 64 lower-case hex.
    /// Compared in constant time.
    pub(super) token_sha256: String,
}

/// The installation bound to the caller's target: the record as read from
/// disk, the CA's bytes bound by their fingerprint, and the control socket's
/// proof key. Held only inside one call; not `Debug`, since it names an
/// installation and carries a key.
struct Bound {
    record: record::IdentityRecord,
    ca_pem: Vec<u8>,
    /// The caller's CA fingerprint, which every probe re-binds the CA by.
    ca_sha256: String,
    /// The proof key of the control socket, from the record's credential
    /// digest — the same 32 bytes the listener loads from
    /// `credential.sha256`.
    key: ProofKey,
}

/// Open the installation at `state` and hold it to `target`.
///
/// The order is the released `verifyManualTarget`'s: device, endpoint and
/// port first, then the bearer in constant time, then the CA by fingerprint.
/// Every refusal is the caller's `Mismatch`: the caller has already decided
/// which of those it was, and nothing here names which one failed.
fn bind(state: &Path, target: &Target) -> Result<(Location, Bound), Refused> {
    let installation = record::Installation::open(state).map_err(|_| Refused::Mismatch)?;
    let location = Location::open(state)?;
    require_manual(location.directory())?;
    let record = installation.record();
    if record.device_id != target.device_id
        || record.endpoint_host != target.endpoint_host
        || record.port != target.port
    {
        return Err(Refused::Mismatch);
    }
    // The bearer: the record's digest against the caller's, in constant
    // time — the released `timingSafeEqual`. Both are the digest of the same
    // token when they agree, so the comparison is on 32 decoded bytes.
    let supplied = manual::decode(&record.token_sha256()).ok_or(Refused::Mismatch)?;
    let expected = manual::decode(&target.token_sha256).ok_or(Refused::Mismatch)?;
    if !bool::from(supplied.ct_eq(&expected)) {
        return Err(Refused::Mismatch);
    }
    let ca_pem = installation.ca_pem().map_err(|_| Refused::Mismatch)?;
    upgrade_auth::Anchor::bind(&ca_pem, &target.ca_sha256).map_err(|_| Refused::Mismatch)?;
    // The record's credential digest IS the control socket's proof key.
    let key = ProofKey::new(supplied);
    let record = record.clone();
    drop(installation);
    Ok((
        location,
        Bound {
            record,
            ca_pem,
            ca_sha256: target.ca_sha256.clone(),
            key,
        },
    ))
}

/// Open the state directory the way the record reader holds it: `0700`, this
/// account's, never through a link, verified on the descriptor kept.
fn open_state(state: &Path) -> Result<Directory, Refused> {
    use rustix::fs::{Mode, OFlags};

    let state: PathBuf = state.components().collect();
    let owned = rustix::fs::open(
        &state,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| Refused::Mismatch)?;
    super::snapshot::directory(owned, Mode::from_raw_mode(0o700)).map_err(|_| Refused::Mismatch)
}

/// The installation is one this mode may manage: a Rust installation
/// started by hand carries the `manual-rust` marker, owner-private `0600`,
/// holding exactly `1\n`. The same rule the installer applies when it
/// creates one, restated here so the two do not depend on each other.
fn require_manual(directory: &Directory) -> Result<(), Refused> {
    let marker = released_private_file_at(
        directory.as_fd(),
        Path::new(MANUAL_MARKER),
        MANUAL_MARKER_BYTES.len() as u64,
    )
    .map_err(|_| Refused::Mismatch)?;
    if marker != MANUAL_MARKER_BYTES {
        return Err(Refused::Mismatch);
    }
    Ok(())
}

/// Where the control socket is, held by a descriptor rather than a path.
///
/// A Unix socket address is at most 107 bytes, and a released state
/// directory's absolute path — before the socket's own name — is routinely
/// longer than that. So the socket is never named by its absolute path here.
/// Instead the state directory is opened once, never through a link, and the
/// socket is reached THROUGH that descriptor as `/proc/self/fd/<n>/<name>`:
/// a short path the kernel resolves to the real entry, so `stat`, `connect`
/// and `unlink` all land inside the directory this handle verified — and
/// whoever renames the directory's path afterwards changes nothing about
/// which directory that is.
struct Location {
    /// The verified state directory.
    directory: Directory,
    /// `/proc/self/fd/<n>`, the short alias of the same directory.
    alias: PathBuf,
}

impl Location {
    /// Open the state directory the way every management action does, and
    /// derive its short alias.
    fn open(state: &Path) -> Result<Self, Refused> {
        let directory = open_state(state)?;
        let alias = PathBuf::from(format!("/proc/self/fd/{}", fd_number(directory.as_fd())));
        Ok(Self { directory, alias })
    }

    /// The verified state directory, for the files read relative to it.
    fn directory(&self) -> &Directory {
        &self.directory
    }

    /// The control socket's entry, reached through the verified directory.
    fn socket(&self) -> PathBuf {
        self.alias.join(SOCKET)
    }

    /// The inode of the control socket's entry, if there is one, without
    /// following a link AT THAT NAME. A link or a non-socket at that name is
    /// not a control socket and is never removed by this module.
    fn inode(&self) -> Result<Option<u64>, Refused> {
        use rustix::fs::{AtFlags, FileType, statat};

        match statat(rustix::fs::CWD, self.socket(), AtFlags::SYMLINK_NOFOLLOW) {
            Ok(facts) if FileType::from_raw_mode(facts.st_mode) == FileType::Socket => {
                Ok(Some(facts.st_ino))
            }
            Ok(_) => Err(Refused::Mismatch),
            Err(rustix::io::Errno::NOENT) => Ok(None),
            Err(_) => Err(Refused::Unavailable),
        }
    }

    /// Remove a dead socket entry, by its inode: only when the name still
    /// resolves to the entry that was seen. The starter holds the account's
    /// lock, so no other starter is clearing the same name at the same
    /// time; the inode check keeps a listener that bound a fresh socket
    /// between the two looks from being removed.
    fn clear(&self, inode: u64) -> Result<(), Refused> {
        use rustix::fs::{AtFlags, unlinkat};

        match self.inode()? {
            Some(current) if current == inode => {
                unlinkat(rustix::fs::CWD, self.socket(), AtFlags::empty())
                    .map_err(|_| Refused::Unavailable)
            }
            _ => Ok(()),
        }
    }
}

fn fd_number(fd: impl rustix::fd::AsFd) -> rustix::fd::RawFd {
    use rustix::fd::AsRawFd;

    fd.as_fd().as_raw_fd()
}

/// This build's own contract digest: the one the listener it spawns will
/// announce, read from the listener's own manifest through the same type
/// the listener builds its identity from.
fn contract_digest() -> Result<String, Refused> {
    LocalDevice::new()
        .map(|device| device.contract_digest().to_owned())
        .map_err(|_| Refused::Unavailable)
}

/// The loopback address of the record's wildcard, on the record's port —
/// the released `requestUpgradeRuntime` rule, and the one `confirm-run` uses.
/// The record owns the rule; this is the manual mode's status on it.
fn loopback(record: &record::IdentityRecord) -> Result<SocketAddr, Refused> {
    record.loopback().ok_or(Refused::Mismatch)
}

/// The `--listen` address of the record: its wildcard and its port.
fn listen(record: &record::IdentityRecord) -> Result<SocketAddr, Refused> {
    let port = u16::try_from(record.port).map_err(|_| Refused::Mismatch)?;
    let ip = match record.bind_host.as_str() {
        "::" => std::net::IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED),
        "0.0.0.0" => std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
        _ => return Err(Refused::Mismatch),
    };
    Ok(SocketAddr::new(ip, port))
}

// ---------------------------------------------------------------------------
// The control socket, from the starter's side
// ---------------------------------------------------------------------------

/// What the control socket said about the listener behind it.
#[derive(Debug, PartialEq, Eq)]
enum Phase {
    /// No socket entry: nothing is running or starting.
    Absent,
    /// An entry nobody is listening on: a listener that died without
    /// cleaning up. Its inode is kept so it can be cleared by identity.
    Stale(u64),
    /// A listener answered `starting`: proposed, not yet committed.
    Starting,
    /// A listener answered `running` and proved itself on the socket.
    Running,
}

/// One connection to the control socket: what the starter does with it.
enum Ask {
    /// Learn the phase and come back.
    Status,
    /// Prove the stop and wait until the listener has taken it.
    Stop,
}

/// Talk to the control socket once. The peer must PROVE itself before its
/// answer counts: the reply carries the proof keyed by the installation's
/// credential, and a reply whose proof does not verify is `Mismatch`, never a
/// phase. The whole conversation is under one bound.
fn ask(location: &Location, key: &ProofKey, ask: Ask) -> Result<Phase, Refused> {
    let path = location.socket();
    let Some(inode) = location.inode()? else {
        return Ok(Phase::Absent);
    };
    let stream = match UnixStream::connect(&path) {
        Ok(stream) => stream,
        // Nobody is listening on that entry: a dead listener's leftover.
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
            return Ok(Phase::Stale(inode));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Phase::Absent),
        Err(_) => return Err(Refused::Unavailable),
    };
    let limit = match ask {
        Ask::Status => manual::CONVERSATION_LIMIT,
        Ask::Stop => STOP_LIMIT,
    };
    let _ = stream.set_read_timeout(Some(limit));
    let _ = stream.set_write_timeout(Some(limit));
    let mut writer = stream.try_clone().map_err(|_| Refused::Unavailable)?;
    let mut reader = BufReader::new(stream);
    let nonce = manual::fresh_nonce().map_err(|_| Refused::Unavailable)?;
    writer
        .write_all(manual::status_request(&nonce).as_bytes())
        .map_err(|_| Refused::Unavailable)?;
    writer.flush().map_err(|_| Refused::Unavailable)?;
    let mut line = String::new();
    let count = reader
        .read_line(&mut line)
        .map_err(|_| Refused::Unavailable)?;
    if count == 0 {
        return Err(Refused::Unavailable);
    }
    let reply = StatusReply::parse(&line).ok_or(Refused::Mismatch)?;
    if !key.matches(
        &reply.proof,
        manual::STATUS,
        &nonce,
        &reply.challenge,
        &reply.phase,
    ) {
        return Err(Refused::Mismatch);
    }
    let phase = match reply.phase.as_str() {
        "starting" => Phase::Starting,
        _ => Phase::Running,
    };
    if matches!(ask, Ask::Status) {
        return Ok(phase);
    }
    // Only send the authenticated command on the connection that proved its
    // identity. The stop proof is bound to this very conversation.
    let proof = key.prove(manual::STOP, &nonce, &reply.challenge, "");
    writer
        .write_all(manual::stop_command(&proof).as_bytes())
        .map_err(|_| Refused::Unavailable)?;
    writer.flush().map_err(|_| Refused::Unavailable)?;
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .map_err(|_| Refused::Unavailable)?;
    let stopped = line
        .strip_prefix("stopped ")
        .map(str::trim_end)
        .ok_or(Refused::Mismatch)?;
    if !key.matches(stopped, manual::STOPPED, &nonce, &reply.challenge, "") {
        return Err(Refused::Mismatch);
    }
    Ok(phase)
}

// ---------------------------------------------------------------------------
// start
// ---------------------------------------------------------------------------

/// Start the manually started HTTPS Device of the installation at `state`,
/// or confirm the one already running. The caller holds the account's lock;
/// nothing here takes one.
///
/// The listener is THIS executable, proved against THIS build's contract.
/// Returns the proof of the running Runtime — the same public facts
/// `confirm-run` prints — so the caller can report a start it has verified.
/// Start is idempotent: a listener that is already `running` and proves
/// itself is returned, and nothing is spawned.
pub(super) fn start(state: &Path, target: &Target) -> Result<upgrade_auth::Proof, Refused> {
    let contract = contract_digest()?;
    let image = executable()?;
    start_inner(state, target, image, &contract)
}

/// Start the installation's listener from a NAMED executable, and prove it
/// against a NAMED contract. The caller holds the account's lock.
///
/// For an upgrade: the package that is about to be declared — or, in
/// recovery, the one that was running before — is not always this
/// executable, and the contract it must announce is the caller's, not this
/// build's. `executable` is the one the caller already verified (an upgrade
/// reaches it through a descriptor of the store entry it checked, as
/// `/proc/self/fd/<n>`); this module only holds it to being a regular,
/// executable file, and never resolves a name of its own.
///
/// Idempotent in the same way [`start`] is: a listener already `running`
/// that proves itself under `contract_digest` is returned, nothing spawned.
pub(super) fn start_with(
    state: &Path,
    target: &Target,
    executable: &Path,
    contract_digest: &str,
) -> Result<upgrade_auth::Proof, Refused> {
    if !wire_digest(contract_digest) {
        return Err(Refused::Mismatch);
    }
    let image = named_executable(executable)?;
    start_inner(state, target, image, contract_digest)
}

/// The executable the caller named, held to being an absolute path of a
/// regular file this account can execute — and to nothing more: the caller
/// already verified WHAT it is, and an upgrade reaches it through a
/// descriptor of the store entry it checked (a `/proc/self/fd/<n>` link, so
/// the entry is followed, not refused as a link). No name is resolved here.
fn named_executable(named: &Path) -> Result<PathBuf, Refused> {
    use std::os::unix::fs::PermissionsExt;
    if !named.is_absolute() {
        return Err(Refused::Mismatch);
    }
    let facts = std::fs::metadata(named).map_err(|_| Refused::Unavailable)?;
    if !facts.is_file() || facts.permissions().mode() & 0o111 == 0 {
        return Err(Refused::Mismatch);
    }
    Ok(named.to_path_buf())
}

/// Whether a listener of the installation at `state` is running, proved
/// against a NAMED contract: the question an upgrade asks of the OLD Runtime,
/// which must announce the OLD contract before anything is stopped. The
/// caller holds the account's lock and compares `proof.contract_digest`
/// itself when it needs the fact.
///
/// Nothing is started and nothing is stopped. `None` is "nothing is running"
/// — no socket, or a dead one; `Some(proof)` is a listener that answered
/// `running` and proved itself over HTTPS, read again afterwards so that a
/// stop or a replacement in between cannot turn an old answer into a fact.
/// A listener still `starting` is not a fact about a running Runtime:
/// `InProgress`.
pub(super) fn running_with(
    state: &Path,
    target: &Target,
    contract_digest: &str,
) -> Result<Option<upgrade_auth::Proof>, Refused> {
    if !wire_digest(contract_digest) {
        return Err(Refused::Mismatch);
    }
    let (location, bound) = bind(state, target)?;
    match ask(&location, &bound.key, Ask::Status)? {
        Phase::Running => {
            let proof = prove(state, &bound, contract_digest)?;
            if ask(&location, &bound.key, Ask::Status)? != Phase::Running {
                return Err(Refused::InProgress);
            }
            Ok(Some(proof))
        }
        // A dead entry is not a running Runtime. It is left for a stop or a
        // start to clear: this call answers a question, it changes nothing.
        Phase::Absent | Phase::Stale(_) => Ok(None),
        Phase::Starting => Err(Refused::InProgress),
    }
}

/// 64 lower-case hex digits: the shape of a contract digest on the wire.
fn wire_digest(text: &str) -> bool {
    crate::http::wire::digest(text)
}

/// The one start path. `image` is the executable to run — this process's
/// own, or the one the caller named and [`named_executable`] admitted —
/// decided BEFORE anything is read, so a bad name is refused whether or not
/// a listener happens to be running. `contract_digest` is the contract the
/// listener must announce and be proved against.
fn start_inner(
    state: &Path,
    target: &Target,
    image: PathBuf,
    contract_digest: &str,
) -> Result<upgrade_auth::Proof, Refused> {
    let (location, bound) = bind(state, target)?;
    // ---- What is behind the control socket decides what to do -----------
    match ask(&location, &bound.key, Ask::Status)? {
        // Already running: prove it over HTTPS and return its proof.
        Phase::Running => {
            let proof = prove(state, &bound, contract_digest)?;
            // A simultaneous stop or replacement cannot turn an old HTTPS
            // answer into success: the phase is read again and must be the
            // same, running listener.
            if ask(&location, &bound.key, Ask::Status)? != Phase::Running {
                return Err(Refused::InProgress);
            }
            return Ok(proof);
        }
        Phase::Starting => return Err(Refused::InProgress),
        Phase::Stale(inode) => location.clear(inode)?,
        Phase::Absent => (),
    }
    // ---- Spawn, prove over HTTPS, then commit ----------------------------
    let mut child = spawn(state, location.directory(), &bound, image)?;
    match committed(state, &location, &bound, contract_digest, &mut child) {
        Ok(proof) => Ok(proof),
        Err(refused) => {
            // Dropping the pipe is the cleanup the listener owes: it sees
            // EOF and takes itself down. What was already committed is
            // stopped the way every listener is stopped.
            drop(child.stdin.take());
            if committed_already(&location, &bound) {
                let _ = stop(state, target);
            }
            let _ = settle(&mut child);
            Err(refused)
        }
    }
}

/// Wait for a listener THIS call spawned to end, within its commit window.
/// The one `kill` in this module is here: the `Child` the operating system
/// handed back — never a PID read from a file — and only after it has had
/// the whole window to take itself down.
fn settle(child: &mut Child) -> Result<(), Refused> {
    let deadline = Instant::now() + EXIT_LIMIT;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return Ok(()),
            Ok(None) if Instant::now() < deadline => std::thread::sleep(POLL),
            // The window closed and it is still there: end it, and reap it.
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(Refused::Unavailable);
            }
            Err(_) => return Err(Refused::Unavailable),
        }
    }
}

/// Whether the listener this call spawned has already been committed, read
/// from the control socket rather than remembered: the commit is the
/// listener's fact, not the starter's.
fn committed_already(location: &Location, bound: &Bound) -> bool {
    matches!(ask(location, &bound.key, Ask::Status), Ok(Phase::Running))
}

/// Spawn the listener: this executable, its own process group, an empty
/// environment plus the two hook names, and two pipes. The listener reads
/// every piece of its own material from the installation's files, exactly
/// as a unit would; nothing of the installation is on its command line or
/// in its environment except the two paths it is told to read from.
fn spawn(
    state: &Path,
    directory: &Directory,
    bound: &Bound,
    image: PathBuf,
) -> Result<Child, Refused> {
    // The listener will hold the Run profile to its own rule at start-up;
    // here it is only required to be an owner-private file, so a profile
    // someone else can write is never handed to a listener.
    if directory_entry_exists(directory, RUN_PROFILE)? {
        released_private_file_at(directory.as_fd(), Path::new(RUN_PROFILE), PRIVATE_LIMIT)
            .map_err(|_| Refused::Mismatch)?;
    }
    released_private_file_at(directory.as_fd(), Path::new(CREDENTIAL), 65)
        .map_err(|_| Refused::Mismatch)?;
    let record = &bound.record;
    let address = listen(record)?;
    let mut command = Command::new(image);
    command
        .arg("http")
        .arg("--listen")
        .arg(address.to_string())
        .arg("--device-id")
        .arg(&record.device_id)
        .arg("--credential-sha256-file")
        .arg(state.join(CREDENTIAL))
        .arg("--tls-bundle-file")
        .arg(state.join(BUNDLE));
    if directory_entry_exists(directory, RUN_PROFILE)? {
        command
            .arg("--run-profile-file")
            .arg(state.join(RUN_PROFILE));
    }
    command
        // The two hook names, and nothing else from this process's
        // environment: no `PATH`, no `HOME`, no inherited variable. The
        // control hook names the STATE DIRECTORY: the listener binds the
        // socket by its bare name relative to its working directory, which
        // is that same directory, because the absolute path of a socket in
        // a released state directory is longer than a Unix socket address.
        .env_clear()
        .env(manual::COMMIT_ENV, "1")
        .env(manual::CONTROL_ENV, state)
        .current_dir(state)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        // Its own process group: the SSH session's terminal and its signals
        // are not the listener's, and the listener outlives the session.
        .process_group(0);
    command.spawn().map_err(|error| match error.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied => Refused::Unavailable,
        _ => Refused::Unavailable,
    })
}

/// The listener is this very executable. Under test only, the test host
/// names the Device binary: a library test's own image is the test runner,
/// not the Device. The name exists in no production build, so nothing a
/// production process inherits can steer what is spawned.
#[cfg(not(test))]
fn executable() -> Result<PathBuf, Refused> {
    std::env::current_exe().map_err(|_| Refused::Unavailable)
}

#[cfg(test)]
fn executable() -> Result<PathBuf, Refused> {
    std::env::var_os("ANYWHERE_TEST_DEVICE_BIN")
        .map(PathBuf::from)
        .ok_or(Refused::Unavailable)
}

/// Whether `name` exists under `directory`, decided without following a link.
fn directory_entry_exists(directory: &Directory, name: &str) -> Result<bool, Refused> {
    use rustix::fs::{AtFlags, statat};

    match statat(directory.as_fd(), name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(_) => Ok(true),
        Err(rustix::io::Errno::NOENT) => Ok(false),
        Err(_) => Err(Refused::Unavailable),
    }
}

/// Wait for the readiness line, prove the listener over HTTPS within the
/// start window, and only then commit. The pipe is the starter's to drop:
/// a failure before the commit byte is written leaves the listener to see
/// EOF and take itself down.
fn committed(
    state: &Path,
    location: &Location,
    bound: &Bound,
    contract_digest: &str,
    child: &mut Child,
) -> Result<upgrade_auth::Proof, Refused> {
    let stdout = child.stdout.take().ok_or(Refused::Unavailable)?;
    let reader = BufReader::new(stdout);
    readiness(reader)?;
    // The listener is serving. Prove it over HTTPS until it answers as the
    // Runtime the caller is about to declare, or the window closes.
    let deadline = Instant::now() + START_LIMIT;
    let proof = loop {
        match prove(state, bound, contract_digest) {
            Ok(proof) => break proof,
            // The listener did not answer, or answered and was not (yet) the
            // expected Runtime: wait, as the released program does. A
            // listener that has already exited ends the wait at once.
            Err(refused) => {
                if let Some(status) = child.try_wait().map_err(|_| Refused::Unavailable)? {
                    return Err(if status.code() == Some(i32::from(PORT_IN_USE)) {
                        Refused::PortInUse
                    } else {
                        Refused::Unavailable
                    });
                }
                if Instant::now() >= deadline {
                    return Err(match refused {
                        Refused::Unproven => Refused::Unproven,
                        _ => Refused::Unavailable,
                    });
                }
                std::thread::sleep(POLL);
            }
        }
    };
    // The proof is this listener's only if the control socket agrees it is
    // the one `starting` behind that name, and nothing replaced it since.
    if ask(location, &bound.key, Ask::Status)? != Phase::Starting {
        return Err(Refused::InProgress);
    }
    let mut stdin = child.stdin.take().ok_or(Refused::Unavailable)?;
    stdin
        .write_all(&[COMMIT])
        .map_err(|_| Refused::Unavailable)?;
    stdin.flush().map_err(|_| Refused::Unavailable)?;
    drop(stdin);
    // Committed. The listener reads the byte on its own thread and only
    // then reports `running`, so the phase is waited for, not assumed: a
    // single read could catch `starting` and misreport a good start as a
    // failure. A listener that took the byte and ended is a failed start.
    let deadline = Instant::now() + START_LIMIT;
    loop {
        match ask(location, &bound.key, Ask::Status) {
            Ok(Phase::Running) => break,
            Ok(Phase::Starting | Phase::Absent | Phase::Stale(_)) if Instant::now() < deadline => {
                if child
                    .try_wait()
                    .map_err(|_| Refused::Unavailable)?
                    .is_some()
                {
                    return Err(Refused::Unavailable);
                }
                std::thread::sleep(POLL);
            }
            Ok(_) => return Err(Refused::Unavailable),
            Err(refused) => return Err(refused),
        }
    }
    // The listener that is `running` now must be the one that was proved
    // over HTTPS before the commit: the same Runtime instance, proved again
    // now that the control socket agrees. A replacement that bound the port
    // in between is caught here, never reported as this start's success.
    let confirmed = prove(state, bound, contract_digest)?;
    if confirmed.runtime_instance_id != proof.runtime_instance_id {
        return Err(Refused::InProgress);
    }
    Ok(proof)
}

/// The listener's readiness line: one JSON object naming the bound address,
/// read under the start window on its own thread — a blocking read on a
/// pipe cannot be timed out, so the deadline is kept by the caller's thread.
/// A listener that exits first closes the pipe, which is the `Ok(0)` case.
fn readiness(reader: BufReader<impl Read + Send + 'static>) -> Result<String, Refused> {
    let (send, receive) = std::sync::mpsc::channel::<io::Result<(usize, String)>>();
    std::thread::spawn(move || {
        let mut reader = reader;
        let mut line = String::new();
        let read = reader.read_line(&mut line).map(|count| (count, line));
        let _ = send.send(read);
    });
    match receive.recv_timeout(START_LIMIT) {
        Ok(Ok((count, line))) if count > 0 => Ok(line),
        Ok(Ok(_)) => Err(Refused::Unavailable),
        Ok(Err(_)) | Err(_) => Err(Refused::Unavailable),
    }
}

/// Prove the running listener over HTTPS: the disk leaf, this build's
/// contract, the record's loopback port, `kind: "run"`. The one probe
/// `confirm-run` runs, with the bearer re-read from disk for each attempt.
fn prove(
    state: &Path,
    bound: &Bound,
    contract_digest: &str,
) -> Result<upgrade_auth::Proof, Refused> {
    let installation = record::Installation::open(state).map_err(|_| Refused::Mismatch)?;
    let leaf = installation.leaf_sha256().map_err(|_| Refused::Mismatch)?;
    let address = loopback(&bound.record)?;
    let anchor = upgrade_auth::Anchor::bind(&bound.ca_pem, &bound.ca_sha256)
        .map_err(|_| Refused::Mismatch)?;
    let target = upgrade_auth::Target::anchored(
        address,
        anchor,
        &bound.record.endpoint_host,
        &bound.record.device_id,
        &leaf,
        contract_digest,
    )
    .map_err(|_| Refused::Mismatch)?;
    let bearer = installation.into_bearer().map_err(|_| Refused::Mismatch)?;
    upgrade_auth::authenticate_blocking(&target, bearer).map_err(|_| Refused::Unproven)
}

// ---------------------------------------------------------------------------
// stop
// ---------------------------------------------------------------------------

/// Stop the manually started HTTPS Device of the installation at `state`.
/// The caller holds the account's lock.
///
/// The listener is reached only through its control socket, and only after
/// it has proved it holds the installation's credential; it then ends by its
/// own graceful shutdown and answers `stopped` with a proof bound to the
/// same conversation. **No PID is ever looked at.** A missing socket, or a
/// dead one cleared by its inode, is a successful stop: there is nothing to
/// stop, and the caller's "stopped" is true.
pub(super) fn stop(state: &Path, target: &Target) -> Result<(), Refused> {
    let (location, bound) = bind(state, target)?;
    match ask(&location, &bound.key, Ask::Status)? {
        Phase::Absent => Ok(()),
        Phase::Stale(inode) => location.clear(inode),
        Phase::Starting => Err(Refused::InProgress),
        Phase::Running => {
            ask(&location, &bound.key, Ask::Stop)?;
            // The listener has taken the stop and is shutting down; it
            // removes its own socket entry as it ends. Wait for the name to
            // go, so a following start does not find a `starting` listener.
            let deadline = Instant::now() + STOP_LIMIT;
            loop {
                match ask(&location, &bound.key, Ask::Status) {
                    Ok(Phase::Absent) => return Ok(()),
                    Ok(Phase::Stale(inode)) => return location.clear(inode),
                    Ok(_) if Instant::now() < deadline => std::thread::sleep(POLL),
                    Ok(_) => return Err(Refused::Unavailable),
                    Err(Refused::Mismatch) => return Err(Refused::Mismatch),
                    Err(_) if Instant::now() < deadline => std::thread::sleep(POLL),
                    Err(_) => return Err(Refused::Unavailable),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustix::fd::AsFd;
    use rustls::pki_types::pem::PemObject;
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    const DEVICE: &str = "manual-process-fixture";
    /// The released token shape: `dc1_` then 43 URL-safe base64 characters.
    const TOKEN: &str = "dc1_synthetic-manual-process-credential_0123456";
    const _: () = assert!(TOKEN.len() == 47);
    /// The SAN on every leaf the fixture issues: an IP literal, as a
    /// released record's `endpointHost` usually is.
    const HOST: &str = "127.0.0.1";

    /// The real Device binary must be named by the test host. A library
    /// test has no `CARGO_BIN_EXE_`; without the name the fixture cannot
    /// spawn a listener, and the cases that need one FAIL rather than pass
    /// silently. (`executable()` reads the same name under `cfg(test)`.)
    fn require_device_binary() {
        assert!(
            std::env::var_os("ANYWHERE_TEST_DEVICE_BIN")
                .is_some_and(|path| PathBuf::from(path).is_absolute()),
            "ANYWHERE_TEST_DEVICE_BIN must name the anywhere-device binary, by absolute path"
        );
    }

    fn private_file(path: &Path, bytes: &[u8]) {
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .unwrap()
            .write_all(bytes)
            .unwrap();
    }

    fn openssl(directory: &Path, arguments: &[&str]) {
        let output = Command::new("openssl")
            .args(arguments)
            .current_dir(directory)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .expect("the test host provides `openssl`");
        assert!(
            output.status.success(),
            "ephemeral certificate generation failed"
        );
    }

    /// A Rust manual installation in the released shape, under a private
    /// temporary root: `0700` state directory, the record, the CA, the
    /// leaf bundle, the credential digest and the `manual-rust` marker.
    struct Installation {
        /// Keeps the root alive until the fixture is dropped; never read.
        _temp: tempfile::TempDir,
        state: PathBuf,
        /// The state directory by descriptor, as the starter holds it.
        location: Location,
        port: i64,
        ca_sha256: String,
    }

    impl Installation {
        fn new() -> Self {
            require_device_binary();
            let temp = tempfile::Builder::new()
                .prefix("device-manual-process-")
                .tempdir()
                .unwrap();
            let root = fs::canonicalize(temp.path()).unwrap();
            let base = root.join(".anywhere-device-runtime");
            std::fs::create_dir(&base).unwrap();
            std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700)).unwrap();
            let state = base.join(record::layout_name(DEVICE));
            std::fs::create_dir(&state).unwrap();
            std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

            // A port nobody holds: bind, read it, release. The starter's
            // listener binds it moments later.
            let probe = std::net::TcpListener::bind((HOST, 0)).unwrap();
            let port = i64::from(probe.local_addr().unwrap().port());
            drop(probe);

            std::fs::write(
                root.join("fixture.cnf"),
                "[req]\ndistinguished_name=dn\n[dn]\n\
                 [ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n\
                 subjectKeyIdentifier=hash\n\
                 [leaf]\nbasicConstraints=critical,CA:FALSE\n\
                 keyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n\
                 subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid:always\n\
                 subjectAltName=IP:127.0.0.1\n",
            )
            .unwrap();
            let work = root.join("work");
            std::fs::create_dir(&work).unwrap();
            openssl(
                &work,
                &[
                    "req",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-sha256",
                    "-days",
                    "1",
                    "-config",
                    "../fixture.cnf",
                    "-extensions",
                    "ca",
                    "-subj",
                    "/CN=Manual Fixture CA",
                    "-keyout",
                    "ca.key.pem",
                    "-out",
                    "ca.pem",
                ],
            );
            openssl(
                &work,
                &[
                    "req",
                    "-new",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-config",
                    "../fixture.cnf",
                    "-subj",
                    "/CN=not-the-san",
                    "-keyout",
                    "leaf.key.pem",
                    "-out",
                    "leaf.csr.pem",
                ],
            );
            openssl(
                &work,
                &[
                    "x509",
                    "-req",
                    "-in",
                    "leaf.csr.pem",
                    "-CA",
                    "ca.pem",
                    "-CAkey",
                    "ca.key.pem",
                    "-CAcreateserial",
                    "-days",
                    "1",
                    "-sha256",
                    "-extfile",
                    "../fixture.cnf",
                    "-extensions",
                    "leaf",
                    "-out",
                    "leaf.pem",
                ],
            );
            let ca_pem = std::fs::read(work.join("ca.pem")).unwrap();
            let der = rustls::pki_types::CertificateDer::from_pem_slice(&ca_pem).unwrap();
            let digest: [u8; 32] = Sha256::digest(der.as_ref()).into();
            let ca_sha256: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
            let bundle = [
                std::fs::read(work.join("leaf.pem")).unwrap(),
                std::fs::read(work.join("leaf.key.pem")).unwrap(),
            ]
            .concat();

            private_file(
                &state.join("identity.json"),
                &serde_json::to_vec(&serde_json::json!({
                    "schema": 1,
                    "artifactDigest": "ab".repeat(32),
                    "deviceId": DEVICE,
                    "endpointHost": HOST,
                    "port": port,
                    "root": root,
                    "bindHost": "0.0.0.0",
                    "token": TOKEN,
                }))
                .unwrap(),
            );
            private_file(&state.join("ca.pem"), &ca_pem);
            private_file(&state.join("tls.pem"), &bundle);
            let mut credential = hex_of(&Sha256::digest(TOKEN.as_bytes()));
            credential.push('\n');
            private_file(&state.join(CREDENTIAL), credential.as_bytes());
            private_file(&state.join(MANUAL_MARKER), MANUAL_MARKER_BYTES);
            // A Run profile the listener admits: no approved launch, so the
            // Device honestly reports `kind: "run"`.
            private_file(
                &state.join(RUN_PROFILE),
                &serde_json::to_vec(&serde_json::json!({"allow_unsandboxed": true, "stdio_cwd": root}))
                    .unwrap(),
            );
            let location = Location::open(&state).expect("the fixture state directory opens");
            Self {
                _temp: temp,
                state,
                location,
                port,
                ca_sha256,
            }
        }

        /// The caller's trusted facts about this installation.
        fn target(&self) -> Target {
            Target {
                device_id: DEVICE.to_owned(),
                endpoint_host: HOST.to_owned(),
                port: self.port,
                ca_sha256: self.ca_sha256.clone(),
                token_sha256: hex_of(&Sha256::digest(TOKEN.as_bytes())),
            }
        }

        /// Where the control socket is, reached the way the starter reaches
        /// it: through the verified state directory's descriptor, never by
        /// an absolute path (which, under `/tmp`, is longer than a Unix
        /// socket address may be).
        fn location(&self) -> &Location {
            &self.location
        }

        /// The control socket's entry, by its short alias.
        fn socket(&self) -> PathBuf {
            self.location.socket()
        }

        /// The installation's own key, to talk to the control socket the
        /// way the starter does.
        fn key(&self) -> ProofKey {
            ProofKey::new(manual::decode(&hex_of(&Sha256::digest(TOKEN.as_bytes()))).unwrap())
        }
    }

    fn hex_of(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    /// Wait for a path to exist (or to be gone), by polling a durable fact
    /// with a deadline that has an order of magnitude of headroom.
    fn until(condition: impl Fn() -> bool) -> bool {
        let deadline = Instant::now() + START_LIMIT;
        loop {
            if condition() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(POLL);
        }
    }

    /// Stops the listener of an installation when dropped, so a case that
    /// panics after it started one never leaves a listener behind on the
    /// test host. A stop of an already-stopped installation is a no-op.
    struct StopOnDrop {
        state: PathBuf,
        target: Target,
    }

    impl StopOnDrop {
        fn new(installation: &Installation) -> Self {
            Self {
                state: installation.state.clone(),
                target: installation.target(),
            }
        }
    }

    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            let _ = stop(&self.state, &self.target);
            let socket = self.state.join(SOCKET);
            let _ = until(|| !socket.exists());
        }
    }

    /// Kills a listener THIS case spawned, when dropped before the case saw
    /// it end: the `Child` the case holds, never a PID from elsewhere. Only
    /// for a case that panics between `spawn` and its own cleanup.
    struct ChildGuard(Option<Child>);

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    use std::fs;

    /// THE end-to-end claim. The starter spawns the real listener, proves
    /// it over HTTPS, commits it, and the control socket reports `running`.
    /// Start is idempotent: the same instance answers again. Stop reaches
    /// the listener only through its socket, the listener ends by itself,
    /// and its socket entry is gone. Nothing on any stream names the token.
    #[test]
    fn start_commits_a_proved_listener_and_stop_ends_it_through_its_socket() {
        let installation = Installation::new();
        let target = installation.target();
        let _guard = StopOnDrop::new(&installation);
        let proof = start(&installation.state, &target).expect("the listener starts");
        assert_eq!(proof.device_id, DEVICE);
        assert_eq!(proof.kind, "run");
        assert_eq!(
            proof.leaf_sha256,
            record::Installation::open(&installation.state)
                .unwrap()
                .leaf_sha256()
                .unwrap()
        );
        assert_eq!(
            ask(installation.location(), &installation.key(), Ask::Status).unwrap(),
            Phase::Running,
            "committed: the control socket reports running"
        );
        let mode = std::fs::metadata(installation.socket())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700, "the control socket is owner-private");

        // Idempotent: nothing is spawned, the same instance answers.
        let again = start(&installation.state, &target).expect("an idempotent start");
        assert_eq!(again.runtime_instance_id, proof.runtime_instance_id);

        stop(&installation.state, &target).expect("the listener stops");
        assert!(
            until(|| !installation.socket().exists()),
            "the listener removed its own socket entry as it ended"
        );
        // Nothing answers on the HTTPS port any more.
        assert!(std::net::TcpStream::connect((HOST, installation.port as u16)).is_err());
        // And a second stop is a successful no-op.
        stop(&installation.state, &target).expect("a second stop has nothing to stop");
    }

    /// THE uncommitted-start claim. A listener whose starter never commits
    /// takes itself down when the pipe closes, and cleans up its socket.
    /// Nothing was ever reported as running.
    #[test]
    fn a_listener_whose_starter_never_commits_takes_itself_down() {
        let installation = Installation::new();
        let location = Location::open(&installation.state).unwrap();
        let bound = Bound {
            record: record::Installation::open(&installation.state)
                .unwrap()
                .record()
                .clone(),
            ca_pem: std::fs::read(installation.state.join("ca.pem")).unwrap(),
            ca_sha256: installation.ca_sha256.clone(),
            key: installation.key(),
        };
        let child = spawn(
            &installation.state,
            location.directory(),
            &bound,
            executable().unwrap(),
        )
        .expect("the listener spawns");
        // If a later assertion panics before the pipe is closed, this guard
        // kills the listener this case spawned; the test host is left clean.
        let mut guard = ChildGuard(Some(child));
        assert!(
            until(|| installation.socket().exists()),
            "the listener bound its control socket"
        );
        // `starting`, and a stop is refused: an unverified listener is never
        // stopped as if it were a running Runtime.
        assert_eq!(
            ask(installation.location(), &bound.key, Ask::Status).unwrap(),
            Phase::Starting
        );
        assert_eq!(
            ask(installation.location(), &bound.key, Ask::Stop),
            Err(Refused::Mismatch),
            "no stop is honoured before commit"
        );
        // The starter goes away without committing: the pipe closes.
        let mut child = guard.0.take().expect("the guard holds the child");
        drop(guard);
        drop(child.stdin.take());
        let deadline = Instant::now() + EXIT_LIMIT;
        loop {
            match child.try_wait().unwrap() {
                Some(status) => {
                    assert_eq!(status.code(), Some(0), "taking itself down is a clean end");
                    break;
                }
                None if Instant::now() < deadline => std::thread::sleep(POLL),
                None => panic!("the uncommitted listener did not take itself down"),
            }
        }
        assert!(
            !installation.socket().exists(),
            "the socket entry was removed"
        );
    }

    /// The caller names the installation and the record confirms it. Another
    /// device, port, CA or credential is refused BEFORE any process exists.
    #[test]
    fn an_installation_that_is_not_the_caller_s_is_refused_before_any_process_exists() {
        let installation = Installation::new();
        for (case, changed) in [
            (
                "another device",
                Target {
                    device_id: "another".into(),
                    ..installation.target()
                },
            ),
            (
                "another port",
                Target {
                    port: installation.port + 1,
                    ..installation.target()
                },
            ),
            (
                "another CA",
                Target {
                    ca_sha256: "0".repeat(64),
                    ..installation.target()
                },
            ),
            (
                "another credential",
                Target {
                    token_sha256: "0".repeat(64),
                    ..installation.target()
                },
            ),
        ] {
            assert_eq!(
                start(&installation.state, &changed).err(),
                Some(Refused::Mismatch),
                "{case}"
            );
            assert_eq!(
                stop(&installation.state, &changed).err(),
                Some(Refused::Mismatch),
                "{case}"
            );
        }
        assert!(!installation.socket().exists(), "nothing was spawned");
        // An installation without the manual marker is not this mode's.
        std::fs::remove_file(installation.state.join(MANUAL_MARKER)).unwrap();
        assert_eq!(
            start(&installation.state, &installation.target()).err(),
            Some(Refused::Mismatch)
        );
    }

    /// The peer must prove itself. A reply whose proof does not verify
    /// against the installation's key is a mismatch, never a phase — so a
    /// socket that merely sits at that name cannot make the starter believe
    /// a listener is running.
    #[test]
    fn a_control_socket_that_does_not_prove_itself_is_a_mismatch() {
        use std::io::{BufRead, BufReader, Read, Write};

        let installation = Installation::new();
        // Something else listening at the control socket's name, in the
        // installation's own directory. It speaks the wire form — a
        // well-formed `running` reply — but keyed by ANOTHER credential, as
        // an impostor that learned the protocol but not the material would.
        // The starter must refuse it as a mismatch, never read it as a phase.
        let listener = std::os::unix::net::UnixListener::bind(installation.socket()).unwrap();
        let impostor = ProofKey::new([9; 32]);
        let other = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            // A failure deadline, not a wait: if the starter never closes its
            // side, the fixture thread must report that instead of hanging.
            reader
                .get_ref()
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut writer = stream;
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let nonce = line.trim().strip_prefix("manual/1 ").unwrap();
            let challenge = manual::fresh_nonce().unwrap();
            let proof = impostor.prove(manual::STATUS, nonce, &challenge, "running");
            let reply = StatusReply {
                phase: "running".to_owned(),
                challenge,
                proof,
            };
            writer.write_all(reply.line().as_bytes()).unwrap();
            writer.flush().unwrap();
            // Stay connected until the starter has finished with this answer:
            // it closes its side on the mismatch, and that EOF is this thread's
            // only exit signal. Reading to EOF is completion-driven, so the
            // fixture no longer holds the socket open for a fixed 500 ms.
            let mut sink = [0u8; 64];
            loop {
                match reader.read(&mut sink) {
                    Ok(0) => break,
                    Ok(_) => (),
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => (),
                    Err(error) => panic!("the starter never closed its control socket: {error}"),
                }
            }
        });
        std::fs::set_permissions(
            installation.socket(),
            std::fs::Permissions::from_mode(0o700),
        )
        .unwrap();
        let key = installation.key();
        assert_eq!(
            ask(installation.location(), &key, Ask::Status),
            Err(Refused::Mismatch),
            "a well-formed reply under another credential is not a phase"
        );
        other.join().unwrap();
        std::fs::remove_file(installation.socket()).unwrap();
    }

    /// A peer that accepts and says nothing is not a mismatch — nothing was
    /// claimed to check — but the host failing to answer: `Unavailable`,
    /// which a caller must not read as "a listener is running".
    #[test]
    fn a_control_socket_that_never_answers_is_unavailable() {
        let installation = Installation::new();
        let listener = std::os::unix::net::UnixListener::bind(installation.socket()).unwrap();
        let other = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let _ = stream;
        });
        let key = installation.key();
        assert_eq!(
            ask(installation.location(), &key, Ask::Status),
            Err(Refused::Unavailable)
        );
        other.join().unwrap();
        std::fs::remove_file(installation.socket()).unwrap();
    }

    /// A dead socket entry is cleared by its inode, and a stop with nothing
    /// behind the name is a successful no-op.
    #[test]
    fn a_dead_socket_is_cleared_by_its_inode() {
        let installation = Installation::new();
        stop(&installation.state, &installation.target()).expect("nothing to stop is a success");
        let dead = std::os::unix::net::UnixListener::bind(installation.socket()).unwrap();
        drop(dead);
        assert!(installation.socket().exists());
        stop(&installation.state, &installation.target()).expect("a dead socket is cleared");
        assert!(!installation.socket().exists());
        // A link or a file at that name is not a control socket and is
        // never removed by this module.
        std::fs::write(installation.socket(), b"not a socket").unwrap();
        assert_eq!(
            stop(&installation.state, &installation.target()),
            Err(Refused::Mismatch)
        );
        assert!(
            installation.socket().exists(),
            "a foreign entry is left alone"
        );
    }

    /// `start_with`: the executable is the one the CALLER named, reached the
    /// way an upgrade reaches it — through a descriptor of the file, as
    /// `/proc/self/fd/<n>`, which is a link the starter must follow, not
    /// refuse — and the contract is the caller's. The same listener comes
    /// up, proves itself under that contract, and is committed.
    #[test]
    fn start_with_runs_the_named_executable_under_the_named_contract() {
        let installation = Installation::new();
        let target = installation.target();
        let _guard = StopOnDrop::new(&installation);
        let contract = contract_digest().unwrap();
        // The Device binary, held by a descriptor and named through it. The
        // descriptor outlives the start: the link resolves through it.
        let image = std::fs::File::open(executable().unwrap()).unwrap();
        let named = PathBuf::from(format!("/proc/self/fd/{}", fd_number(image.as_fd())));
        assert!(
            named.is_symlink(),
            "the fixture names the binary through a link"
        );
        let proof = start_with(&installation.state, &target, &named, &contract)
            .expect("the named executable starts under the named contract");
        assert_eq!(proof.contract_digest, contract);
        assert_eq!(proof.device_id, DEVICE);
        assert_eq!(
            running_with(&installation.state, &target, &contract)
                .unwrap()
                .map(|p| p.runtime_instance_id),
            Some(proof.runtime_instance_id.clone()),
            "running_with under the same contract sees the same instance"
        );
        // A named executable that is not one is refused before anything is
        // spawned: a relative name, a file nobody can execute.
        assert_eq!(
            start_with(
                &installation.state,
                &target,
                Path::new("relative/device"),
                &contract
            )
            .err(),
            Some(Refused::Mismatch)
        );
        let plain = installation.state.join("not-executable");
        std::fs::write(&plain, b"#!").unwrap();
        std::fs::set_permissions(&plain, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            start_with(&installation.state, &target, &plain, &contract).err(),
            Some(Refused::Mismatch)
        );
        // A contract digest of the wrong shape never reaches a listener.
        assert_eq!(
            start_with(&installation.state, &target, &named, "not-a-digest").err(),
            Some(Refused::Mismatch)
        );
    }

    /// `running_with`: the question an upgrade asks of the OLD Runtime.
    /// Nothing running is `None`; a listener under ANOTHER contract is not
    /// "not running" — it answered and did not prove itself, `Unproven` —
    /// so an upgrade can never mistake a foreign Runtime for a stopped one.
    #[test]
    fn running_with_separates_nothing_running_from_a_runtime_of_another_contract() {
        let installation = Installation::new();
        let target = installation.target();
        let contract = contract_digest().unwrap();
        assert_eq!(
            running_with(&installation.state, &target, &contract).unwrap(),
            None,
            "nothing is running"
        );
        let _guard = StopOnDrop::new(&installation);
        start(&installation.state, &target).expect("the listener starts");
        let running = running_with(&installation.state, &target, &contract)
            .expect("a running listener is a fact")
            .expect("and it is running");
        assert_eq!(running.contract_digest, contract);
        let other = if contract.starts_with('a') {
            "b".to_owned()
        } else {
            "a".to_owned()
        } + &contract[1..];
        assert_eq!(
            running_with(&installation.state, &target, &other),
            Err(Refused::Unproven),
            "a Runtime of another contract is not a stopped one"
        );
        assert_eq!(
            running_with(&installation.state, &target, "not-a-digest"),
            Err(Refused::Mismatch)
        );
        // It changes nothing: the listener is still running afterwards.
        assert!(
            running_with(&installation.state, &target, &contract)
                .unwrap()
                .is_some()
        );
    }
}
