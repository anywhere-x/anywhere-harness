//! Standalone Device v11 HTTP binding. Loopback addresses may serve plaintext
//! for the local host only; any other address must terminate TLS here, with a
//! certificate and private key the operator configures explicitly. Request
//! credentials live in the v11 authorization envelope and the listener accepts
//! no forwarded identity on either transport.

mod clock;
// The one clock helper a test reaches from outside the crate: it turns a
// capabilities receipt's own label into the deadline a request carries, with
// the Device's own parser and formatter. Re-exported by both hosts that build
// a listener, under the same name.
#[doc(hidden)]
pub use clock::admission_deadline;
// Public for one caller outside this crate: the Device binary
// (`bin/anywhere-device.rs` is its own crate, so `pub(crate)` does not reach
// it) dispatches the `active-leaf` management subcommand to it. No engine or
// runtime calls it, it is not a v11 operation and adds nothing to the
// contract digest.
pub mod active_leaf;
mod command_paths;
mod command_session;
// The pieces of a Run session that are not platform facts: the launch
// authority, the STDIO MCP scope states and the observation registry. Declared
// once for both the POSIX session here and the Windows one
// (`http_unavailable.rs`), so a Run means the same thing on every host.
#[path = "http/command_session_shared.rs"]
mod command_session_shared;
mod credentials;
mod facts;
// The two hooks of a MANUALLY started listener — commit on stdin and the
// owner-private control socket — compiled wherever `install_management`
// is, since the manual starter lives there. Off unless the trusted starter
// set one environment name; with neither set, `http` is unchanged.
#[cfg(target_os = "linux")]
pub(crate) mod manual;
// Linux installation management, read-only in this batch: the Device binary
// dispatches the `record` subcommand to it. Compiled only where a persistent
// installation exists. Like `active_leaf`, no v11 operation and no contract
// digest; the reader inside stays crate-private, only `dispatch` is public.
#[cfg(target_os = "linux")]
pub mod install_management;
pub mod reverse_ipc;
mod root_risk;
mod ssh_storage_registry;
#[cfg(any(target_os = "linux", test))]
mod ssh_systemd_registry;
mod state;
mod tls;
// HTTP and HTTPS use the same transport on POSIX and Windows.
#[path = "http/transport.rs"]
mod transport;
mod wire;
// The observation stream (SSE) over that transport, shared with the host
// that builds the Windows Run (`http_unavailable.rs`): the opening receipt,
// the event frames, the re-verification on every poll and what closing the
// body retires. It reaches the session through `State`, so each host's own
// session answers.
#[path = "http/observe.rs"]
mod observe;

#[cfg(test)]
use self::transport::MAX_PENDING_CONNECTIONS;
use self::transport::{
    EXEC_RECEIPT_MARGIN, MCP_TOOL_CALL_REPLY_BYTES, SESSION_CONNECTION_LIMIT, serve,
};
#[cfg(test)]
use self::transport::CONNECTION_LIMIT;
// The in-crate test module reads the route table's two paths and the header
// bound through `super::*`; the listener itself reaches them inside
// `transport`.
#[cfg(test)]
use self::transport::{HEADER_LIMIT, IDENTITY_PATH, OPERATION_PATH};

use std::{
    collections::HashSet,
    ffi::OsString,
    fmt,
    io::{self, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::Ordering,
    },
    time::Duration,
};

use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;

use self::{
    credentials::Credential,
    state::{Binding, Caller, CommandDispatch, Lane, State, lane_namespace},
    wire::Envelope,
};
// The in-crate test modules reach the wire schema through `super::*`.
#[cfg(test)]
use self::wire::Schema;
use crate::local_ipc::{Fault, Outcome};

pub const USAGE: &str = "anywhere-device http --listen IP:PORT --device-id ID --credential-sha256-file PATH \
[--run-profile-file PATH] [--tls-cert-file PATH --tls-key-file PATH | --tls-bundle-file PATH]";

#[derive(Debug)]
pub enum StartupError {
    Arguments,
    Listen,
    Credential,
    RunProfile,
    RunPreparation(&'static str),
    Tls,
    Random,
    Clock,
    Protocol,
    Unavailable,
}

impl fmt::Display for StartupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Arguments => USAGE,
            Self::Listen => {
                "Device HTTP requires a bindable loopback IP and port, or TLS for another address"
            }
            Self::Credential => {
                "Device HTTP credential digest must be an owner-private SHA-256 file"
            }
            // Names neither the path nor the content: a supervisor learns the
            // profile is unusable, never what it held.
            Self::RunProfile => {
                "Device HTTP Run profile must be an owner-private file naming a valid Run scope"
            }
            Self::RunPreparation(code) => {
                return write!(f, "Device HTTP could not prepare the configured Run ({code})");
            }
            Self::Tls => "Device HTTP TLS requires a valid certificate and its matching private key",
            Self::Random => "Device HTTP identity allocation failed",
            Self::Clock => "Device HTTP admission clock is unavailable",
            Self::Protocol => "Device HTTP could not initialize the v11 contract",
            Self::Unavailable => "Device HTTP is unavailable",
        })
    }
}

impl std::error::Error for StartupError {}

/// The Run authority a host puts in scope for the public listener. It comes
/// from one owner-private file the operator writes at start-up
/// (`--run-profile-file`), read with the same rules as the credential digest.
/// Nothing else widens it: not a bearer being present, the transport, the
/// operating system or `sandbox: none`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunProfile {
    /// Whether an unsandboxed launch is inside this host's scope. Absent or
    /// `false` keeps every launch that does not ask for the sandbox refused.
    #[serde(default)]
    allow_unsandboxed: bool,
    #[serde(default = "command_session_shared::default_http_mcp")]
    allow_http_mcp: bool,
    /// Scope anchor only. The actual launch directory is supplied on each mcp.open.
    stdio_cwd: PathBuf,
    /// Whether terminals (PTY) are in scope. Off by default: a PTY is an
    /// interactive capability, so the Device declares it only when the host
    /// asks for it *and* the measured start-up probe confirms the host can
    /// serve one. Asking for it grants nothing on its own — every terminal
    /// operation still goes through the same authorization as before.
    #[serde(default)]
    allow_pty: bool,
    /// Host trees protected during restricted sandbox launches (DV-12).
    /// Restricted cwd, log and writable paths are checked against these trees,
    /// and the sandbox enforces the corresponding read and write denials.
    /// Bare launches and file primitives use the system account's permissions.
    #[serde(default)]
    deny_roots: Vec<PathBuf>,
    /// The same trees, resolved to their real paths and kept as the set the
    /// launch admission reads. Not on the wire: it is derived from
    /// `deny_roots` once, at load.
    #[serde(skip)]
    protected: command_paths::ProtectedRoots,
    /// A fixed physical storage registry supplied by a host.
    #[serde(default, deserialize_with = "wire::present")]
    storage_registry: Option<PathBuf>,
}

/// Upper bound of the Run profile file. It holds a path and digests, never
/// material; a larger file is not something this listener reads.
const MAX_RUN_PROFILE_BYTES: u64 = 64 * 1024;

impl RunProfile {
    /// Verify a profile before publishing it, while its working directory
    /// may still be staged. The listener checks filesystem facts at startup.
    pub(in crate::http) fn from_bytes(bytes: &[u8]) -> Result<Self, StartupError> {
        let profile: Self = serde_json::from_slice(bytes).map_err(|_| StartupError::RunProfile)?;
        // The same validity rules the reverse-WS host applies to its RunConfig.
        if !profile.stdio_cwd.is_absolute()
            || profile.stdio_cwd.as_os_str().as_encoded_bytes().contains(&0)
        {
            return Err(StartupError::RunProfile);
        }
        if profile.deny_roots.iter().any(|root| {
            !root.is_absolute()
                || root.parent().is_none()
                || root.as_os_str().as_encoded_bytes().contains(&0)
        }) {
            return Err(StartupError::RunProfile);
        }
        Ok(profile)
    }

    /// Load owner-private configuration, then verify the referenced directories.
    fn load(path: &Path) -> Result<Self, StartupError> {
        let bytes = credentials::private_config(path, MAX_RUN_PROFILE_BYTES)
            .map_err(|_| StartupError::RunProfile)?;
        let mut profile = Self::from_bytes(&bytes)?;
        // A managed launch directory is used by its real identity, so it must
        // exist now and be a directory. Nothing is created for it.
        let cwd = std::fs::canonicalize(&profile.stdio_cwd).map_err(|_| StartupError::RunProfile)?;
        if !cwd.is_dir() {
            return Err(StartupError::RunProfile);
        }
        profile.stdio_cwd = cwd;
        // Every protected tree is read as its real path, so the admission
        // compares the command's real path with the tree's real path and a
        // differently spelt alias cannot slip past. A profile is unusable
        // when a declared tree is relative, holds a NUL, does not exist, or
        // is the filesystem root itself — protecting `/` would leave no
        // command anywhere.
        let mut roots = Vec::with_capacity(profile.deny_roots.len());
        for root in profile.deny_roots.drain(..) {
            let real = std::fs::canonicalize(&root).map_err(|_| StartupError::RunProfile)?;
            if real.parent().is_none() {
                return Err(StartupError::RunProfile);
            }
            roots.push(real);
        }
        profile.protected = command_paths::ProtectedRoots::new(roots);
        Ok(profile)
    }

    /// The fixed authorization domain for HTTP MCP on this listener: a digest
    /// of the whole host configuration. This is the reverse-WS host's own
    /// algorithm, so an HTTP MCP instance opened on one listener is reachable
    /// only from a caller of a listener with the identical configuration.
    fn authorization_scope(&self, operations: &HashSet<String>) -> String {
        let mut operations: Vec<_> = operations.iter().collect();
        // The same tuple the reverse-WS host digests, so an identical
        // configuration has an identical domain.
        operations.sort_unstable();
        let scope = (
            "device-reverse-scope-v1",
            operations,
            self.allow_unsandboxed,
            // Bound as the reverse-WS host binds its own `enable_pty`, so an
            // identical configuration has an identical domain.
            self.allow_pty,
            self.allow_http_mcp,
            &self.stdio_cwd,
        );
        let canonical = serde_json_canonicalizer::to_vec(&scope).expect("a fixed scope serializes");
        format!("{:x}", Sha256::digest(canonical))
    }
}

#[derive(Debug)]
struct Config {
    parent_control: bool,
    addr: SocketAddr,
    device_id: String,
    credential: PathBuf,
    run_profile: Option<PathBuf>,
    tls: Option<tls::Materials>,
}

impl Config {
    fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self, StartupError> {
        let mut parent_control = false;
        let mut addr = None;
        let mut device_id = None;
        let mut credential = None;
        let mut run_profile = None;
        let mut certificate = None;
        let mut key = None;
        let mut bundle = None;
        while let Some(flag) = args.next() {
            if flag == "--parent-control" && !parent_control {
                parent_control = true;
                continue;
            }
            let value = args.next().ok_or(StartupError::Arguments)?;
            match flag.to_str() {
                Some("--listen") if addr.is_none() => {
                    addr = Some(
                        value
                            .to_str()
                            .and_then(|text| text.parse::<SocketAddr>().ok())
                            .ok_or(StartupError::Listen)?,
                    );
                }
                Some("--device-id") if device_id.is_none() => {
                    device_id = Some(
                        value
                            .into_string()
                            .ok()
                            .filter(|id| wire::id(id))
                            .ok_or(StartupError::Arguments)?,
                    );
                }
                Some("--credential-sha256-file") if credential.is_none() => {
                    credential = Some(PathBuf::from(value))
                }
                Some("--run-profile-file") if run_profile.is_none() => run_profile = Some(PathBuf::from(value)),
                Some("--tls-cert-file") if certificate.is_none() => certificate = Some(value),
                Some("--tls-key-file") if key.is_none() => key = Some(value),
                Some("--tls-bundle-file") if bundle.is_none() => bundle = Some(value),
                _ => return Err(StartupError::Arguments),
            }
        }
        let addr = addr.ok_or(StartupError::Arguments)?;
        let tls = tls::Materials::parse(certificate, key, bundle)?;
        // Plaintext reaches no further than the local host. Anything else must
        // have presented a complete TLS pair, and never falls back to loopback.
        if !addr.ip().is_loopback() && tls.is_none() {
            return Err(StartupError::Listen);
        }
        Ok(Self {
            parent_control,
            addr,
            device_id: device_id.ok_or(StartupError::Arguments)?,
            credential: credential.ok_or(StartupError::Arguments)?,
            run_profile,
            tls,
        })
    }
}

/// Foreground service entry point, suitable for supervision by the OS service
/// manager. SIGTERM and Ctrl-C stop the listener and release its connections.
pub fn run(args: impl Iterator<Item = OsString>) -> Result<(), StartupError> {
    run_listener(args, false)
}

/// A separate example binary exercises its private session on an isolated lane.
#[doc(hidden)]
#[cfg(feature = "private-http-shell-test")]
pub fn run_private_shell_fixture(args: impl Iterator<Item = OsString>) -> Result<(), StartupError> {
    run_listener(args, true)
}

/// The saturation proof lowers the fixture's observation capacity through the
/// environment instead of parking real workers. Shipping builds never read
/// this name; the fixture refuses to boot when the value is unusable.
#[cfg(feature = "private-http-shell-test")]
pub const TEST_OBSERVATION_SLOTS_ENV: &str = "ANYWHERE_DEVICE_TEST_OBSERVATION_SLOTS";

fn run_listener(
    args: impl Iterator<Item = OsString>,
    private_shell_fixture: bool,
) -> Result<(), StartupError> {
    let config = Config::parse(args)?;
    let parent = transport::parent_exit(config.parent_control).map_err(|_| StartupError::Unavailable)?;
    let credential = Credential::load(&config.credential)?;
    // Every TLS check runs before the socket exists: an unusable pair never
    // advertises a listener, and the reload story is "restart the Device".
    let tls = match &config.tls {
        Some(materials) => Some(tls::Acceptor::load(materials).map_err(|_| StartupError::Tls)?),
        None => None,
    };
    // An explicit host policy is validated before binding. Never fall back
    // to the default session when a supplied policy cannot be loaded.
    let mut state = State::new(config.device_id, credential)?;
    if let Some(path) = &config.run_profile {
        let profile = RunProfile::load(path)?;
        // Managed HTTPS deployments name their protected trees and storage
        // registry explicitly. That profile scope requires TLS.
        let fixed_scope = !profile.protected.is_empty() || profile.storage_registry.is_some();
        if fixed_scope && tls.is_none() {
            return Err(StartupError::RunProfile);
        }
        state.install_run(profile)?;
    }
    if private_shell_fixture {
        state.command_session = Some(command_session::Session::probe()?);
        // The lowered capacity is part of the fixture's own contract: a test
        // that asks for an unusable value must not run against a guessed one.
        #[cfg(feature = "private-http-shell-test")]
        if let Some(raw) = std::env::var_os(TEST_OBSERVATION_SLOTS_ENV)
            && !raw
                .to_str()
                .and_then(|raw| raw.parse::<usize>().ok())
                .is_some_and(|slots| (1..=state::PROCESS_OBSERVATION_SLOTS).contains(&slots))
        {
            return Err(StartupError::Arguments);
        }
    }
    if state.command_session.is_none() {
        state.install_default_commands()
            .map_err(|fault| StartupError::RunPreparation(fault.code_and_detail().0))?;
    }
    // The manual starter's two hooks are read before any socket exists.
    #[cfg(target_os = "linux")]
    let manual_hooks = {
        let manual = manual::Manual::from_env().map_err(|_| StartupError::Arguments)?;
        (manual.commit || manual.control.is_some()).then(|| (manual, Arc::new(manual::Hooks::new())))
    };
    let state = Arc::new(state);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|_| StartupError::Unavailable)?;
    let result = runtime.block_on(async {
        let listener = TcpListener::bind(config.addr)
            .await
            .map_err(|_| StartupError::Listen)?;
        let addr = listener.local_addr().map_err(|_| StartupError::Listen)?;
        // The manual starter's control socket, bound only now that the HTTPS
        // port is this process's: a port someone else holds ends the start
        // before any socket entry exists. Its proof key is the very digest
        // this listener verifies bearers against; the token never exists here.
        #[cfg(target_os = "linux")]
        let manual_control = match &manual_hooks {
            Some((manual, hooks)) => match &manual.control {
                Some(state) => {
                    let key = manual::ProofKey::from_credential_file(&config.credential)
                        .map_err(|_| StartupError::Credential)?;
                    // `state` names the directory, not the socket: the socket
                    // is bound by its bare name relative to the working
                    // directory, which `bind` proves IS `state`.
                    let (bound, entry) =
                        manual::bind(state).map_err(|_| StartupError::Unavailable)?;
                    Some((
                        manual::Control::new(Arc::clone(hooks), key).serve(bound),
                        entry,
                    ))
                }
                None => None,
            },
            None => None,
        };
        #[cfg(unix)]
        let mut terminated =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .map_err(|_| StartupError::Unavailable)?;
        writeln!(
            io::stdout(),
            "{}",
            json!({"type":"listening", "address":addr.to_string()})
        )
        .and_then(|()| io::stdout().flush())
        .map_err(|_| StartupError::Unavailable)?;
        // The control socket serves beside HTTPS, so the starter can prove
        // the Runtime, commit it and query status while it accepts requests.
        #[cfg(target_os = "linux")]
        let manual_entry = manual_control.map(|(serve, entry)| {
            tokio::spawn(serve);
            entry
        });
        let signals = async {
            tokio::select! { _ = terminated.recv() => (), _ = tokio::signal::ctrl_c() => (), _ = parent => () }
        };
        // Linux manual starts also stop on a failed commit or an authenticated
        // control request. All three triggers use the listener's shutdown path.
        #[cfg(target_os = "linux")]
        let signals = async {
            match &manual_hooks {
                None => signals.await,
                Some((_, hooks)) => {
                    let commit = manual::Commit::new(Arc::clone(hooks));
                    tokio::select! {
                        () = signals => (),
                        () = async {
                            if commit.wait().await.is_ok() {
                                hooks.stop.notified().await;
                            }
                        } => (),
                    }
                }
            }
        };
        let served = serve(listener, state, tls, signals)
            .await
            .map_err(|_| StartupError::Unavailable);
        // The accept loop has returned: whatever ended it, the control
        // socket's entry is removed here, on the listener's own thread — the
        // serving task may be dropped by the runtime before it gets there.
        // Only the entry this process bound is removed, by its inode.
        #[cfg(target_os = "linux")]
        if let Some(entry) = manual_entry {
            manual::cleanup(entry);
        }
        served
    });
    runtime.shutdown_timeout(Duration::from_secs(5));
    result
}

impl State {
    fn new(device_id: String, credential: Credential) -> Result<Self, StartupError> {
        Self::new_bound(device_id, credential, Binding::Http)
    }

    /// Install explicit host constraints before publishing the listener.
    fn install_run(&mut self, profile: RunProfile) -> Result<(), StartupError> {
        // The two scope switches and the HTTP MCP domain are fixed before the
        // profile is taken apart into the session.
        let (allow_unsandboxed, allow_http_mcp) = (profile.allow_unsandboxed, profile.allow_http_mcp);
        let mcp_scope = allow_http_mcp.then(|| profile.authorization_scope(&self.http.operations()));
        // Capture the declared registry path at startup. Launch admission
        // checks its current contents when applying the restricted policy.
        let storage_registry = profile
            .storage_registry
            .as_deref()
            .map(ssh_storage_registry::StorageRegistry::capture)
            .transpose()?;
        self.profile.protect(profile.protected, storage_registry);
        self.command_session = Some(command_session::Session::with_run(
            command_session::RunProfile {
                // Terminals are declared only when the host asked for them;
                // `with_run` then measures whether this host can serve one,
                // and refuses the start rather than promising a PTY it lacks.
                enable_pty: profile.allow_pty,
            },
            command_session::HostAuthority { allow_unsandboxed },
        ).map_err(|fault| StartupError::RunPreparation(fault.code_and_detail().0))?);
        // HTTP MCP is in scope only when the profile says so. The scope digest
        // is what an HTTP MCP instance is bound to; without it no such
        // instance can be opened or reached on this listener.
        self.mcp_authorization_scope = mcp_scope;
        Ok(())
    }

    // ---- The Run hooks, answered from this host's Run session ---------------
    //
    // The decision path in `state` asks five questions about a command and
    // never reads the session. They are answered here, from the one session
    // this host built, exactly as the path read it before the module split.

    /// Whether a Run session serves `operation` on the caller's lane.
    fn serves(&self, private_lane: bool, operation: &str) -> bool {
        self.select_commands(private_lane, operation).is_some()
    }

    /// What the session can serve, as the capabilities receipt reports it.
    fn run_facts(&self, private_lane: bool)
        -> Option<(&'static str, &'static str, (&'static str, &'static str), bool)> {
        self.select_commands(private_lane, "exec").and_then(command_session::Session::facts)
    }

    /// The host's own sandbox verification for a `capabilities` probe.
    fn probe_commands(&self, private_lane: bool, cancelled: &dyn Fn() -> bool) {
        if let Some(session) = self.select_commands(private_lane, "exec") {
            session.probe_sandbox(cancelled);
        }
    }

    /// Serve `operation` through the Run session when it serves it on the
    /// caller's lane; `None` when it does not, and the file primitives answer.
    fn dispatch_commands(&self, dispatch: CommandDispatch<'_>) -> Option<Outcome> {
        let CommandDispatch { request, fingerprint, raw, subject, caller, disconnected, cancelled, .. } = dispatch;
        let operation = request.operation.as_str();
        let commands = self.select_commands(caller.private_lane, operation)?;
        // Set by `authorize`, which admits only a bound lane.
        let binding = self.binding(caller).expect("authorize admits only a bound lane");
        let runtime_closed = || self.closing.load(Ordering::Acquire);
        // Keep the protected roots attached to a restricted launch even
        // while another caller is still verifying the sandbox. The
        // launcher decides whether the mechanism is usable. Its decision
        // cannot remove a host denial (DV-09, DV-28).
        let restricted_launch = command_paths::LAUNCH_OPERATIONS.contains(&operation)
            && (cfg!(target_os = "macos") || operation != "terminal.open")
            && crate::local_ipc::sandbox::Policy::asks_for_sandbox(&request.params);
        let command_paths = || {
            self.profile.command_paths(operation, &request.params, restricted_launch)
        };
        let paths = match command_paths() {
            Ok(paths) => paths,
            Err(fault) => return Some(fault.into()),
        };
        let recheck = || {
            self.authorize(request, caller)?;
            let current = command_paths()?;
            if restricted_launch && current != paths {
                return Err(Fault::rejected("PERMISSION_DENIED", "Device command scope changed before launch"));
            }
            if disconnected() {
                return Err(Fault::rejected(
                    "DEVICE_UNAVAILABLE",
                    "Device request closed before dispatch",
                ));
            }
            Ok(())
        };
        // A dispatched launch belongs to the Device. Dropping its
        // HTTP receipt does not cancel the command or authorize replay.
        let command_cancelled: &dyn Fn() -> bool =
            if matches!(operation, "exec" | "terminal.open") {
                &runtime_closed
            } else {
                cancelled
            };
        let mcp_authority = if operation.starts_with("mcp.") {
            let credential_subject = match self.credential.verify(&request.authorization, binding.transport()) {
                Ok(subject) => subject,
                Err(fault) => return Some(fault.into()),
            };
            Some(command_session::McpAuthority {
                // The namespace names the lane as well as the
                // caller: an MCP instance opened on one lane is
                // not reachable by its handle from the other,
                // even for the same product and session. The
                // lane is a fixed element appended to the
                // credential's own array, so the two lanes keep
                // the same shape and never collide.
                namespace: lane_namespace(
                    request.authorization.mcp_namespace(credential_subject),
                    caller.lane,
                ),
                authorization_domain: self.mcp_authorization_scope.as_deref().map(|scope| {
                    lane_namespace(
                        request.authorization.mcp_authorization_domain(credential_subject, scope),
                        caller.lane,
                    )
                }),
            })
        } else {
            None
        };
        Some(commands.dispatch(
            &self.device,
            request,
            fingerprint,
            raw,
            subject,
            caller.lane,
            mcp_authority.as_ref(),
            if restricted_launch { paths.as_slice() } else { &[] },
            &recheck,
            command_cancelled,
        ))
    }

    // ---- What the transport asks, answered from this host's Run session ----

    fn session_installed(&self) -> bool {
        self.command_session.is_some()
    }

    fn fixture_lane(&self) -> bool {
        self.command_session.as_ref().is_some_and(|session| session.is_fixture())
    }

    /// Retire the session: every process it launched is confirmed gone
    /// within the bound the caller holds, or the end is unconfirmed.
    async fn finish_session(self: &Arc<Self>) -> io::Result<()> {
        self.wait_for_operations().await;
        let Some(_) = &self.command_session else {
            return Ok(());
        };
        let owned = Arc::clone(self);
        let cleanup = tokio::task::spawn_blocking(move || {
            owned
                .command_session
                .as_ref()
                .is_none_or(command_session::Session::finish)
        });
        match cleanup.await {
            Ok(true) => Ok(()),
            _ => Err(io::Error::other("Device process cleanup is unconfirmed")),
        }
    }

    /// An installed session's `exec` may run for its own timeout plus a
    /// margin, never past the session's connection bound; every other
    /// operation keeps the ordinary connection limit.
    fn receipt_window(&self, request: &Envelope, private_lane: bool) -> Duration {
        if self.serves(private_lane, "exec") && request.operation == "exec" {
            return request
                .params
                .get("timeout_ms")
                .and_then(serde_json::Value::as_u64)
                .map_or(self.receipt_budget, |milliseconds| {
                    Duration::from_millis(milliseconds)
                        .saturating_add(EXEC_RECEIPT_MARGIN)
                        .min(SESSION_CONNECTION_LIMIT)
                });
        }
        self.receipt_budget
    }

    /// The session that serves `operation` on this lane. A session belongs to
    /// exactly one lane, decided by who authorized it: the fixture session
    /// answers only the private test path and a host session answers only the
    /// public routes. Deriving the lane from the session itself keeps a
    /// fixture session from ever being reachable through a public route.
    fn select_commands(
        &self,
        private_lane: bool,
        operation: &str,
    ) -> Option<&command_session::Session> {
        self.command_session
            .as_ref()
            .filter(|session| private_lane == session.is_fixture() && session.handles(operation))
    }

    // ---- What the reverse lane asks of the Run, answered from this host ----

    fn install_reverse_run(
        &mut self,
        run: reverse_ipc::RunConfig,
        authorization_scope: Option<String>,
    ) -> Result<(), Fault> {
        self.command_session = Some(command_session::Session::reverse(
            run.enable_pty,
            command_session::HostAuthority { allow_unsandboxed: run.allow_unsandboxed },
        )?);
        self.mcp_authorization_scope = authorization_scope;
        Ok(())
    }

    /// Whether every process this Runtime launched is confirmed gone.
    fn finish_commands(&self) -> bool {
        self.command_session.as_ref().is_none_or(command_session::Session::finish)
    }
}

// The shared loopback HTTP tests also run through the Windows listener.
#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod tests;
// The public Run profile: start-up authority, the default refusal of an
// unsandboxed launch, and the private profile file. A sibling of `tests` so
// this batch's tests never touch the HTTPS certificate section above.
#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod run_tests;
// The management subcommand that reads the running listener's leaf from the
// handshake: its three kept-apart outcomes, and that the leaf it reports is
// the one the peer presented, never a file. In-process, like `run_tests`.
#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod active_leaf_tests;
