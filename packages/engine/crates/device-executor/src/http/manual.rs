//! The two hooks a MANUALLY started HTTPS listener owes the account that
//! started it: a commit channel and a control socket.
//!
//! A listener under systemd is supervised: the manager starts it, watches it
//! and stops it by signal. A listener started by the manual starter
//! (`install_management::manual_process`) has no supervisor, so two things
//! need an owner:
//!
//! * **Committing the start.** The starter must not report success until the
//!   running Runtime has proved itself over HTTPS. Until then the listener
//!   is only *proposed*: if the starter goes away — its SSH channel closes,
//!   it is killed, it decides not to — the listener must take itself down
//!   rather than run uncommitted. [`Commit`] is that channel.
//! * **Stopping it, without a PID.** A bare PID is a guess that the process
//!   behind it is still the one that was started. [`Control`] lets a stop
//!   prove, with the installation's own credential, that it comes from the
//!   account that owns the listener, and the listener then ends by the same
//!   graceful shutdown a signal starts.
//!
//! # The order is the safety argument
//!
//! 1. Both hooks are OFF unless the starter set the matching environment
//!    name. With neither set, `http` behaves exactly as before.
//! 2. The control socket answers `status` from the first moment, so the
//!    starter can see `starting`, but it **refuses every `stop` before
//!    commit**. An uncommitted listener has not been verified; letting a
//!    stop "succeed" against it would report the stop of something that was
//!    never a running Runtime.
//! 3. Commit is one byte on stdin, read while the listener is ALREADY
//!    SERVING HTTPS — never a wait in front of `serve`. The starter proves
//!    the Runtime over HTTPS first and writes the byte only then, so a
//!    committed listener is by construction one that has been verified.
//!    EOF, another byte, or the deadline ends the listener through the
//!    graceful shutdown.
//! 4. A proved `stop` resolves the same future SIGTERM does. One shutdown
//!    path, one exit status, one process cleanup.
//!
//! # The proof key is the credential digest, and why that is enough
//!
//! The listener holds only `SHA-256(token)` — that is all
//! `--credential-sha256-file` gives it — so the released Node protocol's
//! `HMAC(token, …)` cannot be computed here. Every proof in this module is
//! keyed by those 32 bytes instead. Within the boundary this socket lives
//! in — the installation's `0700` state directory, this account only — the
//! digest and the token are equally readable (`credential.sha256` and
//! `identity.json` are both `0600` files of that account), so keying by the
//! digest gives the same guarantee the released protocol gives: only a
//! process of this account that already holds the installation's material
//! can produce a proof. The proof is bound to the one conversation it was
//! computed for (both nonces and the phase), so it cannot be replayed into
//! another connection or another command. The wire form deliberately
//! differs from the released one, so a Rust listener can never be driven
//! by, or mistaken for, the Node daemon's `manual.sock`.
//!
//! # Nothing here is an entrance
//!
//! No subcommand, no argument, no v11 operation. The starter passes two
//! environment names: a switch, and an absolute path inside the
//! installation's own state directory. No material travels in either.

use std::{
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use hmac::{Hmac, Mac};
use sha2::Sha256;

use super::wire::hex;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
    sync::Notify,
};

/// The switch: present in the listener's environment when it was started by
/// the trusted manual starter and must wait for commit on stdin.
pub(crate) const COMMIT_ENV: &str = "ANYWHERE_DEVICE_MANUAL_COMMIT";
/// The state directory the control socket lives in, as an absolute path.
/// Present only when the starter bound the listener to one; the socket
/// itself is bound by its bare name relative to the working directory, which
/// the starter made this same directory (see [`bind`]).
pub(crate) const CONTROL_ENV: &str = "ANYWHERE_DEVICE_MANUAL_CONTROL";
/// The one byte the starter writes on the listener's stdin to commit.
pub const COMMITTED: u8 = 0x01;
/// The released `manualStartTimeout`: how long an uncommitted listener
/// waits for its commit before taking itself down.
pub const COMMIT_LIMIT: Duration = Duration::from_secs(40);
/// The released `manualControlTimeout`: one bound on a whole control
/// conversation, fragmented input included.
pub const CONVERSATION_LIMIT: Duration = Duration::from_millis(1500);
/// The released bound on one control line.
const MAX_LINE: usize = 384;
/// The control socket's name inside the state directory.
pub const NAME: &str = "control.sock";

/// The wire prefix of every request and status reply.
const PROTOCOL: &str = "manual/1";
const STARTING: &str = "starting";
const RUNNING: &str = "running";

/// What the listener was asked to do, read from its environment once,
/// before any socket exists.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Manual {
    /// Whether to wait for commit on stdin.
    pub(crate) commit: bool,
    /// Where to bind the control socket.
    pub(crate) control: Option<PathBuf>,
}

impl Manual {
    /// Read the two names. A control path that is not absolute is refused:
    /// the starter names a path inside a directory it verified, and a
    /// relative one would resolve wherever the listener happens to run.
    pub(crate) fn from_env() -> Result<Self, io::Error> {
        let commit = std::env::var_os(COMMIT_ENV).is_some();
        let control = match std::env::var_os(CONTROL_ENV) {
            Some(path) => {
                let path = PathBuf::from(path);
                if !path.is_absolute() {
                    return Err(io::ErrorKind::InvalidInput.into());
                }
                Some(path)
            }
            None => None,
        };
        Ok(Self { commit, control })
    }
}

// ---------------------------------------------------------------------------
// The proof, written once for both ends
// ---------------------------------------------------------------------------

/// The key every proof is computed with: the 32 bytes of `SHA-256(token)`.
///
/// Not `Debug`, no accessor: it is the installation's credential in the one
/// form a Rust listener holds it. Built from a digest, never from the token.
pub struct ProofKey(HmacSha256);

type HmacSha256 = Hmac<Sha256>;

impl ProofKey {
    /// Key every proof by the credential digest the listener verifies
    /// bearers against — the same 32 bytes on both ends.
    pub fn new(credential_digest: [u8; 32]) -> Self {
        Self(
            HmacSha256::new_from_slice(&credential_digest).expect("any length is a valid HMAC key"),
        )
    }

    /// The listener's own key, from the very file it loads its credential
    /// from (`--credential-sha256-file`), read with the same owner-private
    /// rule. The file holds `SHA-256(token)` as 64 hex digits and a newline;
    /// nothing else is a credential digest, and the token never exists here.
    pub(crate) fn from_credential_file(path: &Path) -> Result<Self, io::Error> {
        let bytes = super::credentials::private_config(path, 65)
            .map_err(|_| io::ErrorKind::PermissionDenied)?;
        let text = std::str::from_utf8(&bytes).map_err(|_| io::ErrorKind::InvalidData)?;
        let text = text.strip_suffix('\n').unwrap_or(text);
        let digest = decode(text).ok_or(io::ErrorKind::InvalidData)?;
        Ok(Self::new(digest))
    }

    /// The proof for `purpose` in one conversation, bound to both nonces
    /// and the phase: 64 lower-case hex digits.
    pub fn prove(&self, purpose: &str, nonce: &str, challenge: &str, phase: &str) -> String {
        let mut mac = self.0.clone();
        mac.update(purpose.as_bytes());
        mac.update(b"\0");
        mac.update(nonce.as_bytes());
        mac.update(b"\0");
        mac.update(challenge.as_bytes());
        mac.update(b"\0");
        mac.update(phase.as_bytes());
        let proof = mac.finalize().into_bytes();
        hex(&proof)
    }

    /// Whether `proof` is exactly what [`Self::prove`] gives for the same
    /// inputs, compared in constant time. A malformed proof is not the proof.
    pub fn matches(
        &self,
        proof: &str,
        purpose: &str,
        nonce: &str,
        challenge: &str,
        phase: &str,
    ) -> bool {
        let Some(proof) = decode(proof) else {
            return false;
        };
        let mut mac = self.0.clone();
        mac.update(purpose.as_bytes());
        mac.update(b"\0");
        mac.update(nonce.as_bytes());
        mac.update(b"\0");
        mac.update(challenge.as_bytes());
        mac.update(b"\0");
        mac.update(phase.as_bytes());
        mac.verify_slice(&proof).is_ok()
    }
}

/// The purposes a proof is computed for, as the wire names them.
pub const STATUS: &str = "status";
pub const STOP: &str = "stop";
pub const STOPPED: &str = "stopped";

/// 32 random bytes as 64 lower-case hex digits: a nonce or a challenge.
pub fn fresh_nonce() -> Result<String, io::Error> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| io::ErrorKind::Other)?;
    Ok(hex(&bytes))
}

/// Whether `text` is 64 lower-case hex digits: the shape of every nonce,
/// challenge and proof on the wire.
pub fn hex64(text: &str) -> bool {
    super::wire::digest(text)
}


/// 64 lower-case hex digits as 32 bytes, or `None` for any other shape.
pub fn decode(text: &str) -> Option<[u8; 32]> {
    if !hex64(text) {
        return None;
    }
    let mut bytes = [0u8; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(bytes)
}

/// The status request line the starter sends.
pub fn status_request(nonce: &str) -> String {
    format!("{PROTOCOL} {nonce}\n")
}

/// The stop command line, sent only on a connection that already proved
/// itself.
pub fn stop_command(proof: &str) -> String {
    format!("{STOP} {proof}\n")
}

/// One status reply as the listener sends it.
#[derive(Debug, PartialEq, Eq)]
pub struct StatusReply {
    pub phase: String,
    pub challenge: String,
    pub proof: String,
}

impl StatusReply {
    /// The wire form of one status reply.
    pub fn line(&self) -> String {
        format!(
            "{PROTOCOL} {} {} {}\n",
            self.phase, self.challenge, self.proof
        )
    }

    /// Parse one status reply line, or `None` for anything else. The line
    /// is exactly as read from the socket, terminator included: one `\n`
    /// ends it and nothing else may follow the proof.
    pub fn parse(line: &str) -> Option<Self> {
        let line = line.strip_suffix('\n')?;
        // Exactly one space separates the protocol word from the phase;
        // a line with two, or with a leading space, is not this wire form.
        let rest = line.strip_prefix(PROTOCOL)?;
        let mut words = rest.strip_prefix(' ')?.split(' ');
        let phase = words.next()?;
        let challenge = words.next()?;
        let proof = words.next()?;
        if words.next().is_some()
            || !matches!(phase, STARTING | RUNNING)
            || !hex64(challenge)
            || !hex64(proof)
        {
            return None;
        }
        Some(Self {
            phase: phase.to_owned(),
            challenge: challenge.to_owned(),
            proof: proof.to_owned(),
        })
    }
}

/// The `stopped` reply line, after a proved stop was honoured.
pub fn stopped_line(proof: &str) -> String {
    format!("{STOPPED} {proof}\n")
}

/// The one refusal the control socket speaks: a stop asked before commit.
pub const REFUSED_STARTING: &str = "refused starting\n";

// ---------------------------------------------------------------------------
// The commit channel
// ---------------------------------------------------------------------------

/// The shared state of both hooks.
pub(crate) struct Hooks {
    committed: AtomicBool,
    /// Resolved by a proved `stop`; the listener's shutdown awaits it.
    pub(crate) stop: Notify,
}

impl Hooks {
    pub(crate) fn new() -> Self {
        Self {
            committed: AtomicBool::new(false),
            stop: Notify::new(),
        }
    }

    /// Whether the start was committed. Read by the control socket to
    /// decide whether a `stop` may be honoured.
    pub(crate) fn committed(&self) -> bool {
        self.committed.load(Ordering::Acquire)
    }
}

/// The commit channel: stdin, read for exactly one byte under a deadline.
///
/// Nothing is read until [`Commit::wait`] is polled, and it is polled
/// BESIDE the HTTPS accept loop, never in front of it — the starter can
/// prove the Runtime over HTTPS before it commits, which is the whole point.
pub(crate) struct Commit {
    hooks: Arc<Hooks>,
}

impl Commit {
    pub(crate) fn new(hooks: Arc<Hooks>) -> Self {
        Self { hooks }
    }

    /// Resolve when the start is committed, or when the listener must take
    /// itself down: EOF, a byte that is not `COMMITTED`, or the deadline.
    /// `Ok(())` is "committed, keep running"; `Err(())` is "end now".
    pub(crate) async fn wait(&self) -> Result<(), ()> {
        let byte = tokio::time::timeout(COMMIT_LIMIT, read_one()).await;
        match byte {
            Ok(Ok(COMMITTED)) => {
                self.hooks.committed.store(true, Ordering::Release);
                Ok(())
            }
            _ => Err(()),
        }
    }
}

/// Read one byte from the listener's stdin on a blocking worker, so the
/// runtime keeps serving HTTPS while the read waits. The starter holds the
/// write end of this pipe, so EOF is always eventual.
async fn read_one() -> io::Result<u8> {
    let (send, receive) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let mut byte = [0u8; 1];
        let read = io::stdin().read(&mut byte);
        let _ = send.send(read.ok().filter(|count| *count == 1).map(|_| byte[0]));
    });
    receive
        .await
        .unwrap_or(None)
        .ok_or(io::ErrorKind::UnexpectedEof.into())
}

// ---------------------------------------------------------------------------
// The control socket
// ---------------------------------------------------------------------------

/// Every way binding the control socket refuses.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BindError {
    /// 48: something already holds the name — another listener, or a dead
    /// socket the stop path clears.
    Taken,
    /// 44: the host could not bind the socket or set its mode.
    Unavailable,
}

/// Bind the control socket inside the state directory `state` names,
/// under the released owner-private rules: created by THIS process, mode
/// exactly `0700`, and nothing already at that name is replaced or removed.
///
/// The socket is bound by its bare name, relative to the working directory
/// — so the absolute path of the state directory is never handed to the
/// kernel. That is deliberate: a Unix socket address is at most 107 bytes,
/// and a released state directory (`…/.anywhere-device-runtime/anywhere-device-<64
/// hex>/control.sock`) is routinely longer than that. The starter made the
/// state directory this process's working directory; before anything is
/// bound, THAT is verified — the directory named by `state` and the working
/// directory must be one and the same, by device and inode — so the bare
/// name can only ever land where `state` says.
pub(crate) fn bind(state: &Path) -> Result<(UnixListener, u64), BindError> {
    use rustix::fs::{AtFlags, FileType, Mode, OFlags, fstat, openat, statat, unlinkat};

    // The working directory IS the state directory, by identity.
    let named = openat(
        rustix::fs::CWD,
        state,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| BindError::Unavailable)?;
    let here = openat(
        rustix::fs::CWD,
        ".",
        OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| BindError::Unavailable)?;
    let same =
        |a: &rustix::fs::Stat, b: &rustix::fs::Stat| a.st_dev == b.st_dev && a.st_ino == b.st_ino;
    match (fstat(&named), fstat(&here)) {
        (Ok(named), Ok(here)) if same(&named, &here) => (),
        _ => return Err(BindError::Unavailable),
    }
    drop(named);
    drop(here);
    // Refuse to bind over anything: a live socket is another listener, and a
    // file or a link is not ours to remove. Only the stop path clears a
    // dead socket, by its inode.
    match statat(rustix::fs::CWD, NAME, AtFlags::SYMLINK_NOFOLLOW) {
        Err(rustix::io::Errno::NOENT) => (),
        Ok(_) => return Err(BindError::Taken),
        Err(_) => return Err(BindError::Unavailable),
    }
    // The entry is created under the process's umask, which is not this
    // module's to assume — so the bind runs under the released mask `077`
    // and the umask is restored at once. This is the listener's start-up,
    // before its runtime has spawned a task, so the mask is this thread's
    // alone. The mode is then read back FROM THE PATH (`lstat`): a socket's
    // own descriptor reports the kernel's socket object, not the directory
    // entry, and it is the entry's mode that keeps other accounts out.
    let mask = rustix::process::umask(Mode::from_raw_mode(0o077));
    let bound = UnixListener::bind(NAME);
    rustix::process::umask(mask);
    let listener = bound.map_err(|_| BindError::Unavailable)?;
    let entry = match statat(rustix::fs::CWD, NAME, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(facts) => facts,
        Err(_) => {
            let _ = unlinkat(rustix::fs::CWD, NAME, AtFlags::empty());
            return Err(BindError::Unavailable);
        }
    };
    let served = FileType::from_raw_mode(entry.st_mode) == FileType::Socket
        && entry.st_mode & 0o777 == 0o700;
    if !served {
        let _ = unlinkat(rustix::fs::CWD, NAME, AtFlags::empty());
        return Err(BindError::Unavailable);
    }
    Ok((listener, entry.st_ino))
}

/// The control socket side.
pub(crate) struct Control {
    hooks: Arc<Hooks>,
    key: ProofKey,
}

impl Control {
    /// Build the server side.
    pub(crate) fn new(hooks: Arc<Hooks>, key: ProofKey) -> Self {
        Self { hooks, key }
    }

    /// Serve control conversations until the listener is asked to stop.
    pub(crate) async fn serve(self, listener: UnixListener) {
        let this = Arc::new(self);
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                biased;
                () = this.hooks.stop.notified() => break,
                accepted = listener.accept() => {
                    let (stream, _) = match accepted {
                        Ok(accepted) => accepted,
                        // A socket taken away from under the listener is the
                        // end of serving it; a refused or reset connection
                        // is only that connection's end.
                        Err(error) if matches!(error.kind(), io::ErrorKind::ConnectionAborted | io::ErrorKind::Interrupted) => continue,
                        Err(_) => break,
                    };
                    let this = Arc::clone(&this);
                    tasks.spawn(async move {
                        let _ = tokio::time::timeout(CONVERSATION_LIMIT, this.converse(stream)).await;
                    });
                }
            }
        }
        tasks.shutdown().await;
    }

    /// One control conversation, bounded as a whole.
    async fn converse(&self, mut stream: tokio::net::UnixStream) -> io::Result<()> {
        let nonce = match read_line(&mut stream).await {
            Ok(line) => line
                .strip_prefix(PROTOCOL)
                .and_then(|rest| rest.strip_prefix(' '))
                .map(str::to_owned),
            Err(_) => None,
        };
        let Some(nonce) = nonce.filter(|nonce| hex64(nonce)) else {
            return Ok(());
        };
        let Some(challenge) = fresh_nonce().ok() else {
            return Ok(());
        };
        let phase = if self.hooks.committed() {
            RUNNING
        } else {
            STARTING
        };
        let proof = self.key.prove(STATUS, &nonce, &challenge, phase);
        let reply = StatusReply {
            phase: phase.to_owned(),
            challenge: challenge.clone(),
            proof,
        };
        stream.write_all(reply.line().as_bytes()).await?;
        stream.flush().await?;
        // A status-only caller closes here and the read below ends at EOF.
        let command = match read_line(&mut stream).await {
            Ok(command) => command,
            Err(_) => return Ok(()),
        };
        let Some(stop) = command
            .strip_prefix(STOP)
            .and_then(|rest| rest.strip_prefix(' '))
        else {
            return Ok(());
        };
        // THE phase boundary: no stop is honoured before commit.
        if !self.hooks.committed() {
            stream.write_all(REFUSED_STARTING.as_bytes()).await?;
            return stream.flush().await;
        }
        if !self.key.matches(stop, STOP, &nonce, &challenge, "") {
            return Ok(());
        }
        self.hooks.stop.notify_one();
        let stopped = self.key.prove(STOPPED, &nonce, &challenge, "");
        stream.write_all(stopped_line(&stopped).as_bytes()).await?;
        stream.flush().await
    }
}

/// Remove the socket entry this listener created, by the ENTRY's inode as
/// it was read from the path when the socket was bound ([`bind`]): only
/// when the name still resolves to that same entry. A replacement placed by
/// someone else is left alone.
///
/// By its bare name, relative to the listener's working directory — which
/// the starter made the state directory — for the reason [`bind`] gives:
/// the absolute path of a state directory is routinely longer than a Unix
/// socket address may be.
///
/// Called by the listener once its HTTPS accept loop has returned, on the
/// listener's own thread — never from the serving task, which the runtime
/// may drop before it reaches this.
pub(crate) fn cleanup(entry: u64) {
    use rustix::fs::{AtFlags, statat, unlinkat};

    let remove = match statat(rustix::fs::CWD, NAME, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(current) if current.st_ino == entry => unlinkat(rustix::fs::CWD, NAME, AtFlags::empty()),
        _ => return,
    };
    let _ = remove;
}

/// Read one line of at most `MAX_LINE` bytes, ending in `\n`, without the
/// terminator. Anything past the bound, not UTF-8, or cut short is an error.
async fn read_line(stream: &mut tokio::net::UnixStream) -> io::Result<String> {
    let mut line = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        let count = stream.read(&mut byte).await?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if byte[0] == b'\n' {
            return String::from_utf8(line).map_err(|_| io::ErrorKind::InvalidData.into());
        }
        line.push(byte[0]);
        if line.len() > MAX_LINE {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_encodes_every_byte_exactly() {
        // Every byte, both nibbles: a mask that dropped a bit would map
        // two bytes to one pair and quietly weaken every proof.
        for byte in 0..=255u8 {
            assert_eq!(hex(&[byte]), format!("{byte:02x}"));
        }
        assert_eq!(hex(&[0x00, 0xff, 0x0a, 0xa0, 0x55]), "00ff0aa055");
        assert_eq!(hex(&[0x01, 0x02, 0x04, 0x08]), "01020408");
    }

    #[test]
    fn a_proof_is_bound_to_its_conversation_and_purpose() {
        let key = ProofKey::new([7; 32]);
        let nonce = fresh_nonce().unwrap();
        let challenge = fresh_nonce().unwrap();
        let proof = key.prove(STATUS, &nonce, &challenge, STARTING);
        assert!(hex64(&proof));
        // The proof is the HMAC of the exact wire inputs, not a function of
        // a damaged encoder: it decodes to the bytes the HMAC produced.
        let expected = {
            let mut mac = HmacSha256::new_from_slice(&[7u8; 32]).unwrap();
            mac.update(STATUS.as_bytes());
            mac.update(b"\0");
            mac.update(nonce.as_bytes());
            mac.update(b"\0");
            mac.update(challenge.as_bytes());
            mac.update(b"\0");
            mac.update(STARTING.as_bytes());
            mac.finalize().into_bytes().to_vec()
        };
        assert_eq!(decode(&proof).unwrap().to_vec(), expected);
        assert!(key.matches(&proof, STATUS, &nonce, &challenge, STARTING));
        // Another purpose, nonce, challenge or phase is another proof.
        assert!(!key.matches(&proof, STOP, &nonce, &challenge, STARTING));
        assert!(!key.matches(&proof, STATUS, &challenge, &nonce, STARTING));
        assert!(!key.matches(&proof, STATUS, &nonce, &challenge, RUNNING));
        assert!(!key.matches(&proof, STATUS, &nonce, &challenge, ""));
        // Another key, and a malformed proof.
        assert!(!ProofKey::new([8; 32]).matches(&proof, STATUS, &nonce, &challenge, STARTING));
        assert!(!key.matches(&proof.to_uppercase(), STATUS, &nonce, &challenge, STARTING));
        assert!(!key.matches("", STATUS, &nonce, &challenge, STARTING));
    }

    #[test]
    fn the_wire_forms_round_trip_and_refuse_anything_else() {
        let reply = StatusReply {
            phase: RUNNING.to_owned(),
            challenge: "a".repeat(64),
            proof: "b".repeat(64),
        };
        assert_eq!(StatusReply::parse(&reply.line()).unwrap(), reply);
        for other in [
            format!("manual/1 stopping {} {}\n", "a".repeat(64), "b".repeat(64)),
            format!("manual/1 running {} {}\n", "A".repeat(64), "b".repeat(64)),
            format!(
                "manual/1 running {} {} extra\n",
                "a".repeat(64),
                "b".repeat(64)
            ),
            format!("manual/2 running {} {}\n", "a".repeat(64), "b".repeat(64)),
            String::new(),
            // The separator is exactly one space: two, or none, is not the form.
            format!("manual/1  running {} {}\n", "a".repeat(64), "b".repeat(64)),
            format!("manual/1running {} {}\n", "a".repeat(64), "b".repeat(64)),
            // The terminator is one `\n` and it is required.
            format!("manual/1 running {} {}", "a".repeat(64), "b".repeat(64)),
            format!("manual/1 running {} {}\r\n", "a".repeat(64), "b".repeat(64)),
        ] {
            assert!(StatusReply::parse(&other).is_none(), "{other:?}");
        }
        assert_eq!(
            status_request(&"c".repeat(64)),
            format!("manual/1 {}\n", "c".repeat(64))
        );
        assert_eq!(
            stop_command(&"d".repeat(64)),
            format!("stop {}\n", "d".repeat(64))
        );
        assert_eq!(
            stopped_line(&"e".repeat(64)),
            format!("stopped {}\n", "e".repeat(64))
        );
    }
}
