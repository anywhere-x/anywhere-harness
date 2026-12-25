//! Windows HTTP(S) and reverse WS use the same command host, Job ownership
//! and managed MCP pool. An optional deployment profile can constrain launches
//! or request a verified PTY. The local IPC entry uses its own transport.

use std::{ffi::OsString, fmt, io::{self, Write}, path::{Path, PathBuf}, sync::Arc, time::Duration};

// The parts of the listener that are plain protocol and arithmetic. They are
// compiled from the listener's own files, so both lanes here parse,
// authenticate and answer exactly as the listener's lanes do.
#[path = "http/clock.rs"]
mod clock;
// The one clock helper a test reaches from outside the crate: it turns a
// capabilities receipt's own label into the deadline a request carries, with
// the Device's own parser and formatter. The Run listener re-exports it under
// the same name (`http::admission_deadline`), so a test reaches it the same
// way on every host.
#[doc(hidden)]
pub use clock::admission_deadline;
#[path = "http/command_paths.rs"]
mod command_paths;
#[path = "http/credentials.rs"]
mod credentials;
#[path = "http/facts.rs"]
mod facts;
#[path = "http/command_session_windows.rs"]
mod command_session_windows;
#[path = "http/command_session_shared.rs"]
mod command_session_shared;
#[path = "http/observe.rs"]
mod observe;
#[path = "http/state.rs"]
mod state;
#[path = "http/transport.rs"]
mod transport;
#[path = "http/tls.rs"]
mod tls;
#[path = "http/wire.rs"]
mod wire;

#[path = "http/reverse_ipc.rs"]
pub mod reverse_ipc;

// Both lanes are the listener's own files and name their parent module's
// Runtime and reply types directly; here that parent is this module, so the
// names are re-exported under the same spelling.
use self::{
    state::{Binding, Caller, State},
    transport::{EXEC_RECEIPT_MARGIN, MCP_TOOL_CALL_REPLY_BYTES, SESSION_CONNECTION_LIMIT, serve},
};
use crate::local_ipc::{Fault, Outcome};

/// The listener's usage line, shared by the Device CLI on every host.
pub const USAGE: &str = "anywhere-device http --listen IP:PORT --device-id ID --credential-sha256-file PATH \
[--run-profile-file PATH] [--tls-cert-file PATH --tls-key-file PATH | --tls-bundle-file PATH]";

/// Why a binding of this Device did not start. The variants the Runtime can
/// raise are the Runtime's; the listener's own reasons carry the same text
/// the Run listener gives them (`http.rs`), so a supervisor reads one
/// diagnostic on every host.
#[derive(Debug)]
pub enum StartupError {
    Arguments,
    Listen,
    Credential,
    RunProfile,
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
            Self::Tls => "Device HTTP TLS requires a valid certificate and its matching private key",
            Self::Random => "Device HTTP identity allocation failed",
            Self::Clock => "Device HTTP admission clock is unavailable",
            Self::Protocol => "Device HTTP could not initialize the v11 contract",
            Self::Unavailable => "Device HTTP is unavailable",
        })
    }
}

impl std::error::Error for StartupError {}

/// The listener's command line. A
/// loopback address may serve plaintext; any other address must bring a TLS
/// bundle, and never falls back to loopback (DV-42). The two-file TLS shape
/// needs a certificate file, whose "not writable by others" check is a
/// security-descriptor fact this host does not read yet, so it is refused
/// here as TLS material this host cannot verify — the bundle shape is the
/// one that works. A Run profile names the host's launch scope and is read
/// with the same rules as the credential digest. Without one, the standard
/// session serves Shell, processes and MCP.
struct Config {
    parent_control: bool,
    addr: std::net::SocketAddr,
    device_id: String,
    credential: PathBuf,
    run_profile: Option<PathBuf>,
    tls: Option<tls::Materials>,
}

/// The Run authority a host puts in scope for the public listener, in the
/// shape this host serves. It comes from one owner-private file the operator
/// writes at start-up (`--run-profile-file`), read with the same rules as
/// the credential digest. Nothing else widens it: not a bearer being
/// present, the transport, the operating system or `sandbox: none`.
///
/// It carries **no path policy**. A non-sandboxed launch reaches the file
/// system with the process account's own permissions and nothing narrower
/// (DV-34). The POSIX profile's protected trees and storage registry are
/// Unix facts, refused here by name rather than ignored: a host that wrote
/// them must learn they are not in force, never believe they are.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RunProfile {
    /// Whether an unsandboxed launch is inside this host's scope. Absent or
    /// `false` keeps every launch that does not ask for the sandbox refused.
    #[serde(default)]
    allow_unsandboxed: bool,
    /// Scope anchor only. The actual launch directory is supplied on each mcp.open.
    stdio_cwd: PathBuf,
    /// Whether terminals are in scope. `true` requires a passing PTY probe.
    #[serde(default)]
    allow_pty: bool,
    #[serde(default = "command_session_shared::default_http_mcp")]
    allow_http_mcp: bool,
}

/// Upper bound of the Run profile file. It holds a path, never material;
/// a larger file is not something this listener reads.
const MAX_RUN_PROFILE_BYTES: u64 = 64 * 1024;

impl RunProfile {
    /// Load the profile an operator named. A file that is not private to
    /// this account, is not an ordinary file, or does not hold exactly this
    /// shape refuses the start; the listener never runs on a guessed profile.
    fn load(path: &Path) -> Result<Self, StartupError> {
        let bytes = credentials::private_config(path, MAX_RUN_PROFILE_BYTES)
            .map_err(|_| StartupError::RunProfile)?;
        let mut profile: Self = serde_json::from_slice(&bytes).map_err(|_| StartupError::RunProfile)?;
        if !profile.stdio_cwd.is_absolute()
            || profile.stdio_cwd.as_os_str().as_encoded_bytes().contains(&0)
        {
            return Err(StartupError::RunProfile);
        }
        // A managed launch directory is used by its real identity, so it must
        // exist now and be a directory. Nothing is created for it.
        let cwd = std::fs::canonicalize(&profile.stdio_cwd).map_err(|_| StartupError::RunProfile)?;
        if !cwd.is_dir() {
            return Err(StartupError::RunProfile);
        }
        profile.stdio_cwd = cwd;
        Ok(profile)
    }
}

impl Config {
    fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self, StartupError> {
        let mut parent_control = false;
        let mut addr = None;
        let mut device_id = None;
        let mut credential = None;
        let mut certificate = None;
        let mut key = None;
        let mut bundle = None;
        let mut run_profile = None;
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
                            .and_then(|text| text.parse::<std::net::SocketAddr>().ok())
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
                Some("--tls-cert-file") if certificate.is_none() => certificate = Some(value),
                Some("--tls-key-file") if key.is_none() => key = Some(value),
                Some("--tls-bundle-file") if bundle.is_none() => bundle = Some(value),
                Some("--run-profile-file") if run_profile.is_none() => run_profile = Some(PathBuf::from(value)),
                _ => return Err(StartupError::Arguments),
            }
        }
        let addr = addr.ok_or(StartupError::Arguments)?;
        let tls = tls::Materials::parse(certificate, key, bundle)?;
        // Plaintext reaches no further than the local host.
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

/// Foreground service entry point: the Device over HTTP. Ctrl-C stops
/// the listener and releases its connections.
pub fn run(args: impl Iterator<Item = OsString>) -> Result<(), StartupError> {
    let config = Config::parse(args)?;
    let parent = transport::parent_exit(config.parent_control).map_err(|_| StartupError::Unavailable)?;
    let credential = credentials::Credential::load(&config.credential)?;
    // Every TLS check runs before the socket exists: unusable material never
    // advertises a listener (DV-46).
    let tls = match &config.tls {
        Some(materials) => Some(tls::Acceptor::load(materials).map_err(|_| StartupError::Tls)?),
        None => None,
    };
    let mut state = State::new(config.device_id, credential)?;
    // An explicit host policy is validated before binding. Never fall back
    // to the default session when a supplied policy cannot be loaded.
    if let Some(path) = &config.run_profile {
        let profile = RunProfile::load(path)?;
        state.install_run(profile)?;
    } else {
        state.install_default_commands().map_err(|_| StartupError::Unavailable)?;
    }
    let state = Arc::new(state);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|_| StartupError::Unavailable)?;
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind(config.addr)
            .await
            .map_err(|_| StartupError::Listen)?;
        let addr = listener.local_addr().map_err(|_| StartupError::Listen)?;
        let ready = serde_json::json!({"type":"listening", "address":addr.to_string()});
        writeln!(io::stdout(), "{ready}")
            .and_then(|()| io::stdout().flush())
            .map_err(|_| StartupError::Unavailable)?;
        // A signal handler that cannot be installed ends the listener with
        // a fixed failure, the way the Run listener reports it, never a
        // panic and never a listener that cannot be stopped.
        let mut signal = Ok(());
        let shutdown = async {
            tokio::select! {
                _ = parent => (),
                result = tokio::signal::ctrl_c() => signal = result,
            }
        };
        let served = serve(listener, state, tls, shutdown).await;
        match (served, signal) {
            (Ok(()), Ok(())) => Ok(()),
            _ => Err(StartupError::Unavailable),
        }
    })
}

impl self::state::State {
    fn new(device_id: String, credential: credentials::Credential) -> Result<Self, StartupError> {
        Self::new_bound(device_id, credential, Binding::Http)
    }

    /// Install explicit host constraints before publishing the listener.
    fn install_run(&mut self, profile: RunProfile) -> Result<(), StartupError> {
        let (allow_unsandboxed, enable_pty) = (profile.allow_unsandboxed, profile.allow_pty);
        let authorization_scope = if profile.allow_http_mcp {
            let config = reverse_ipc::RunConfig {
                allow_unsandboxed, enable_pty, allow_http_mcp: true,
                stdio_cwd: profile.stdio_cwd.clone(),
            };
            Some(config.authorization_scope(&self.http.operations()).map_err(|_| StartupError::RunProfile)?)
        } else { None };
        self.command_session = Some(command_session_windows::Session::with_run(
            command_session_windows::RunProfile { enable_pty },
            command_session_windows::HostAuthority { allow_unsandboxed },
        ).map_err(|_| StartupError::RunProfile)?);
        self.mcp_authorization_scope = authorization_scope;
        Ok(())
    }

    // ---- What the transport asks ------------------------------------------
    //
    fn session_installed(&self) -> bool {
        self.command_session.is_some()
    }

    /// No private fixture session exists here, so the fixture's path prefix
    /// is never a v11 route.
    fn fixture_lane(&self) -> bool {
        false
    }

    /// Retire the session when one is installed: every tree the Runtime owes
    /// reclamation for is confirmed gone, or the end is unconfirmed. With no
    /// session nothing was launched, so there is nothing to confirm.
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
                .is_none_or(command_session_windows::Session::finish)
        });
        match cleanup.await {
            Ok(true) => Ok(()),
            _ => Err(io::Error::other("Device process cleanup is unconfirmed")),
        }
    }

    /// An installed session's `exec` may run for its own timeout plus a
    /// margin, never past the session's connection bound; every other
    /// operation keeps the ordinary connection limit.
    fn receipt_window(&self, request: &wire::Envelope, private_lane: bool) -> Duration {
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
}

impl self::state::State {
    // ---- The Run hooks -----------------------------------------------------
    //
    /// Whether the session serves `operation` on the caller's lane.
    fn serves(&self, private_lane: bool, operation: &str) -> bool {
        self.select_commands(private_lane, operation).is_some()
    }

    /// What the session can serve, as the capabilities receipt reports it.
    fn run_facts(&self, private_lane: bool)
        -> Option<(&str, &str, (&str, &str), bool)> {
        Some(self.select_commands(private_lane, "exec")?.facts())
    }

    #[cfg(target_os = "windows")]
    fn run_private_tmp(&self, private_lane: bool) -> Option<&str> {
        self.select_commands(private_lane, "exec")?.private_tmp()
    }

    /// Verify the actual host mechanism only for an explicit capability probe.
    fn probe_commands(&self, private_lane: bool, cancelled: &dyn Fn() -> bool) {
        if let Some(session) = self.select_commands(private_lane, "exec") {
            session.probe_sandbox(cancelled);
        }
    }

    /// Serve `operation` through the session when it serves it on the
    /// caller's lane; `None` when it does not, and the file primitives answer.
    fn dispatch_commands(&self, dispatch: self::state::CommandDispatch<'_>) -> Option<Outcome> {
        let self::state::CommandDispatch { request, raw, fingerprint, subject, caller, disconnected, cancelled, .. } = dispatch;
        let operation = request.operation.as_str();
        let commands = self.select_commands(caller.private_lane, operation)?;
        // Set by `authorize`, which admits only a bound lane.
        let binding = self.binding(caller).expect("authorize admits only a bound lane");
        let runtime_closed = || self.closing.load(std::sync::atomic::Ordering::Acquire);
        // The caller is re-verified right before the spawn, and a request
        // whose connection went away is refused before anything is created.
        // No path is re-admitted: a non-sandboxed launch reaches the file
        // system with the process account's own permissions (DV-34).
        let recheck = || {
            self.authorize(request, caller)?;
            if disconnected() {
                return Err(Fault::rejected(
                    "DEVICE_UNAVAILABLE",
                    "Device request closed before dispatch",
                ));
            }
            Ok(())
        };
        // A dispatched launch belongs to the Device. Dropping its HTTP
        // receipt does not cancel the command or authorize replay; the
        // observation operations still end with the request.
        let command_cancelled: &dyn Fn() -> bool = if operation == "exec" || operation == "terminal.open" {
            &runtime_closed
        } else {
            cancelled
        };
        // An MCP call is bound to the caller the credential verified: the
        // namespace is the credential's own array with the lane appended, so
        // an instance opened on one lane is not reachable from the other even
        // for the same product and session. The HTTP pool additionally binds
        // instances to the host's explicit authorization scope.
        let mcp_authority = if operation.starts_with("mcp.") {
            let credential_subject = match self.credential.verify(&request.authorization, binding.transport()) {
                Ok(subject) => subject,
                Err(fault) => return Some(fault.into()),
            };
            Some(command_session_windows::McpAuthority {
                namespace: self::state::lane_namespace(
                    request.authorization.mcp_namespace(credential_subject),
                    caller.lane,
                ),
                authorization_domain: self.mcp_authorization_scope.as_deref().map(|scope| {
                    self::state::lane_namespace(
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
            subject.as_ref(),
            caller.lane,
            mcp_authority.as_ref(),
            &recheck,
            command_cancelled,
        ))
    }

    /// The session that serves `operation` on this lane. A session answers
    /// only the public (non-fixture) routes, exactly as the Run listener's
    /// host derives the lane from the session itself.
    fn select_commands(
        &self,
        private_lane: bool,
        operation: &str,
    ) -> Option<&command_session_windows::Session> {
        self.command_session
            .as_ref()
            .filter(|session| !private_lane && session.handles(operation))
    }

    // ---- What the reverse lane asks of the Run ---------------------------

    fn install_reverse_run(
        &mut self,
        run: reverse_ipc::RunConfig,
        authorization_scope: Option<String>,
    ) -> Result<(), Fault> {
        self.command_session = Some(command_session_windows::Session::reverse(
            run.enable_pty,
            command_session_windows::HostAuthority { allow_unsandboxed: run.allow_unsandboxed },
        )?);
        self.mcp_authorization_scope = authorization_scope;
        Ok(())
    }

    /// Whether every process this Runtime launched is confirmed gone.
    fn finish_commands(&self) -> bool {
        self.command_session.as_ref().is_none_or(command_session_windows::Session::finish)
    }

}

#[cfg(all(test, windows))]
#[path = "http/tests.rs"]
mod tests;
