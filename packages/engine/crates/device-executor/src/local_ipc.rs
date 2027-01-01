//! Private inherited-stdio binding for a trusted Local host (DV-28, DV-30).
//!
//! Each frame is a four-byte big-endian length followed by one UTF-8 JSON object.
//! The child sends `ready` first. Independent requests can complete out of order. A
//! private observation demand may wait independently and return one correlated
//! stream event. Ready declares the Local operations and observation support,
//! and shares the Device manifest identity.
//!
//! The trusted host owns the private pipes. The request's `root` is the base
//! for resolving relative paths under the device process's OS permissions.
//! After sending a write, the host needs a complete, matching reply to establish
//! publication certainty. A lost reply leaves the result unknown (DV-34).

// The command stack (Shell, launcher, job ownership, process registry) uses
// only rustix and std APIs that both hosts provide. It is compiled on macOS
// and Linux; the sandbox mechanism stays a per-host fact (DV-09). MCP is
// built on both hosts, STDIO and fixed-endpoint HTTP alike, and is declared
// by the private Local binding only when the trusted launcher supplies its
// bootstrap. The binding authorizes HTTP separately from STDIO, so the two
// transports are never reported as one capability.
// Chunked append (DV-52): the segmented mode `file.write` and
// `asset.unpack` share. Pure `std` plus the crate's own publication and
// archive code, so it compiles on every host the two primitives do.
pub(crate) mod append;
mod asset;
mod asset_platform;
mod commands;
pub(crate) mod directories;
mod directory;
#[cfg(any(target_os = "macos", target_os = "linux", windows))]
mod exec_control;
// The narrow exit fact every consumer of a process ending reads. Consumers
// are the POSIX Shell, process log and PTY (macOS/Linux) and the Windows
// command host. The type is shared and `signal()` is already `None` off Unix,
// so only its gate widens.
#[cfg(any(
    target_os = "macos",
    target_os = "linux",
    target_os = "windows"
))]
mod exit_fact;
mod files;
// The request-side parse of `fingerprint_auth_identity`. The shared
// `crate::fingerprint` module owns the identity type and its wire shape; this
// one only reads it back from a frame, which the shared module does not do
// because the HTTP binding never parses it from a request body.
mod identity;
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod job;
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod launch;
// The Runtime-owned MCP owner: the STDIO pool on every supported host, the
// HTTP pool on macOS and Linux only. Whether a host *declares* `mcp.*` is
// not decided here: it is decided by the bootstrap a trusted launcher hands
// a dedicated child (see `mcp::local`), so a generic Local pipe declares
// nothing and refuses every `mcp.*` request as unsupported.
#[cfg(any(
    target_os = "macos",
    target_os = "linux",
    target_os = "windows"
))]
pub(crate) mod mcp;
pub(crate) mod mutation;
mod observation_lane;
// DV-21's PowerShell selection rules, carried by the Device itself. They are
// pure strings and lists with no platform dependency, so they compile on every
// host; only the Windows command host runs a probe with them. They declare no
// capability: whether a host serves `exec` is decided by that probe and by
// the ready frame's own bounds, never by the rules alone. The module is `pub`
// behind `doc(hidden)` because the test that pinned them is an integration
// test — a separate crate, which could not reach a private module.
#[doc(hidden)]
pub mod powershell_rules;
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod process;
// How a background process ended, and the status/wait/termination field sets
// both owners answer with. Declared once so a POSIX and a Windows frame carry
// the same shape and text; the owners differ only in the values they supply.
#[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
mod process_end;
mod process_observation;
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(crate) mod run;
// The request's `policy` is pure data and one reading; the seatbelt profile
// and the Linux plan are the mechanisms and stay on their own hosts. Compiled
// everywhere so the launch authority, the command-path admission and the
// launch all ask the SAME "does this ask for the sandbox" question.
pub(crate) mod sandbox;
mod scan;
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod shell;
// The POSIX terminal stack (PTY allocation, launcher, job ownership, job-tree
// ownership), wired into the private Local binding on macOS and Linux.
// Whether a host actually declares terminals is not decided here: the binding
// runs the real probe at start-up, which allocates a PTY, launches, resizes,
// feeds input and reads the exit on that host, and only a passing probe
// creates a registry. A host where any step fails declares no terminal
// operation. The probe has run on macOS; on Linux it has been type-checked
// but not yet run on a real host.
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod terminal;
// Byte retention and the one-event observation demands of a terminal
// (DV-32). Pure `std`, with no platform API, so the Windows registry
// (`windows_terminal`) shares it instead of carrying a second copy: a
// Windows terminal's output is retained, gapped and delivered by the same
// code a POSIX one's is.
#[cfg(any(
    target_os = "macos",
    target_os = "linux",
    target_os = "windows"
))]
mod terminal_stream;
// The terminal-registry contract that is not a platform fact: the request
// shapes, ownership, input de-duplication, resize ordering, dimensions and
// answer shapes the POSIX and Windows registries both serve. Declared once so
// the two cannot drift.
#[cfg(any(
    target_os = "macos",
    target_os = "linux",
    target_os = "windows"
))]
mod terminal_registry;
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod tree;
#[cfg(windows)]
#[path = "local_ipc/tree_windows.rs"]
mod tree;
// The Windows command host: DV-21's interpreter probe joined to the Job
// crate's launch, serving a strictly foreground, unsandboxed `exec` and the
// launch half of `terminal.open`. No feature gate: whether this host serves
// `exec` is decided by the real probe at start-up, not by a build flag, and a
// host with no usable PowerShell declares no command operation.
#[cfg(target_os = "windows")]
mod windows_exec;
// The Windows background process owner: what `exec` promotes and
// what a foreground `exec` becomes when its budget runs out, over the Job
// crate's launch. Like the terminal registry it exists only after the real
// DV-07 probe passed on this host — a tree was started in a Job and read to
// its own exit — so a host where any step fails declares no process
// operation.
#[cfg(target_os = "windows")]
mod windows_process;
// The Windows terminal registry: the owner of what `open_terminal` starts,
// answering `terminal.open/status/input/resize/output/close` and
// `observation.close` over the private Local binding. Like the POSIX registry it
// exists only after the real DV-11 probe passed on this host — a terminal was
// really created, fed, read, resized and closed — so a host where any step
// fails declares no terminal operation. Background processes are not this
// registry's: on Windows they are owned by `windows_process` above and served
// through the process-observation lane (`Commands::process_observation`) once
// the DV-07 probe passed, so a host that passed DV-11 alone declares
// terminals and no process operation.
#[cfg(target_os = "windows")]
mod windows_terminal;
// The Windows command session's owner assembly: the crate-visible face the
// authenticated bindings (`http`, reverse-ipc) reach the Windows command host
// and the background process owner through. It owns the same owners the
// private Local binding probes, and exists by the same rule — only after the
// real probes passed on this host. It authorizes nothing itself: the
// authenticated binding's session decides who may launch and re-checks the
// caller right before the spawn.
#[cfg(target_os = "windows")]
pub(crate) mod command_host_windows;

use std::{
    error::Error,
    fmt,
    io::{self, Read, Write},
    sync::Arc,
    time::Duration,
};

use observation_lane::{CLOSE, Incoming, Lane, NEXT};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};

// The versions this build speaks, and the only statement of them in this crate: they are the
// generated manifest's own numbers (`contract`), so a contract whose version moved without
// this build moving, or the reverse, does not build. Plain constants, so every use stays a
// constant expression. Pairing is decided by these two numbers and nothing else (DV-26): a
// peer speaks the same frame or it does not, and any change a peer could notice raises one.
pub const IPC_VERSION: u32 = crate::contract::LOCAL_IPC_VERSION;
pub const PROTOCOL_VERSION: u32 = crate::contract::PROTOCOL_VERSION;
pub const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_FILE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_FILE_WRITE_BYTES: usize = 20 * 1024 * 1024;
/// The chunked appends and snapshots one Runtime keeps in progress at once
/// (DV-52), and how long one may go unnamed before the Runtime releases it.
/// Public because they are the Device's own statement of its bounds: a caller
/// that drives a transfer reads them instead of assuming a number.
pub use append::{APPEND_IDLE_AFTER, MAX_APPEND_ENTRIES};
const MAX_ID_LENGTH: usize = 256;
pub(crate) const FILE_OPERATIONS: &[&str] = &[
    "file.stat",
    "file.read",
    "file.write",
    "file.list",
    "search",
    "glob",
    "asset.pack",
    "asset.unpack",
];

/// The one wake handle of this crate, on every host. `observation_lane::Wake`
/// is the single declaration and that module is compiled everywhere, so this
/// alias is too: the POSIX session reaches it as `run::Wake`, and the Windows
/// one and the shared `http::state` re-export reach it as THIS name — and all
/// of them are the same type, so a terminal cursor and a process cursor hand
/// each other's handle back on either host.
pub(crate) use observation_lane::Wake;

/// The generated private-frame schema, read for the one ceiling that is not an
/// `id`: DV-21's `shell_syntax`. The manifest is not touched: its members are
/// pairing facts, and a length bound is not one of them. Keeping the number in
/// the schema means the Device and the SDK read the same declaration instead
/// of each carrying a literal.
///
/// The Windows command host reads this to declare `exec`: `commands::Commands`
/// and `command_host_windows` both call [`shell_syntax_max`], and their own
/// tests read it directly. So it is consumed on the Windows build, not only by
/// the frame tests; on macOS and Linux it has no caller but those tests.
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
const LOCAL_FRAME_SCHEMA: &str =
    include_str!("../../../../device-protocol/contracts/device-local-frame.schema.json");

/// The `shell_syntax` ceiling declared by the generated schema, or `None` when
/// the schema carries no usable bound. `None` is never replaced by a default:
/// a Device that guessed a bound could declare a frame the peer would refuse.
#[cfg_attr(not(target_os = "windows"), allow(dead_code))]
fn shell_syntax_max() -> Option<usize> {
    shell_syntax_max_from(LOCAL_FRAME_SCHEMA)
}

/// The same read over any schema text, so the no-bound cases are testable
/// without editing the generated file.
fn shell_syntax_max_from(schema: &str) -> Option<usize> {
    #[derive(Deserialize)]
    struct Schema {
        #[serde(rename = "$defs")]
        defs: Defs,
    }
    #[derive(Deserialize)]
    struct Defs {
        local_ready: LocalReady,
    }
    #[derive(Deserialize)]
    struct LocalReady {
        properties: Properties,
    }
    #[derive(Deserialize)]
    struct Properties {
        shell_syntax: ShellSyntax,
    }
    #[derive(Deserialize)]
    struct ShellSyntax {
        // JSON Schema spells it camelCase; without the rename serde looks for
        // `max_length`, finds nothing, and the bound silently reads as absent.
        #[serde(rename = "maxLength")]
        max_length: Option<usize>,
    }
    let schema: Schema = serde_json::from_str(schema).ok()?;
    schema
        .defs
        .local_ready
        .properties
        .shell_syntax
        .max_length
        .filter(|bound| *bound > 0)
}

/// Dispatch the process bootstrap modes of the owned device binary.
#[doc(hidden)]
pub fn internal_child() -> Option<std::process::ExitCode> {
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    return launch::internal_child(std::env::args_os().skip(1));
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    None
}

pub(crate) fn timestamp(value: std::time::SystemTime) -> io::Result<String> {
    files::timestamp(value)
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(crate) fn account_home() -> Option<std::path::PathBuf> {
    shell::Shell::account(&|| false).map(sandbox::Account::into_home)
}

/// Stable, redacted channel failure. After `ReplyLost` the caller has no
/// receipt, so a potentially dispatched operation must not be replayed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionError {
    StartupUnavailable,
    InvalidFrame,
    FrameTooLarge,
    ReadFailed,
    ReplyLost,
    CleanupUnverified,
}

impl SessionError {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidFrame => "INVALID_ARGUMENT",
            Self::FrameTooLarge => "RESOURCE_EXHAUSTED",
            Self::StartupUnavailable | Self::ReadFailed => "DEVICE_UNAVAILABLE",
            Self::ReplyLost | Self::CleanupUnverified => "RESULT_UNKNOWN",
        }
    }

    fn detail(self) -> &'static str {
        match self {
            Self::StartupUnavailable => "Local device could not open the private channel",
            Self::InvalidFrame => "Invalid Local request frame",
            Self::FrameTooLarge => "Local frame exceeds the size limit",
            Self::ReadFailed => "Local request pipe failed",
            Self::ReplyLost => "Local reply could not be delivered",
            Self::CleanupUnverified => "Local process group cleanup is unconfirmed",
        }
    }
}

impl fmt::Display for SessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.detail())
    }
}

impl Error for SessionError {}

/// Execution identity shared by the device bindings.
#[derive(Clone)]
pub struct LocalDevice {
    runtime_instance_id: String,
}

/// Confirm that a manifest text speaks the versions this build reads, or a startup failure.
///
/// `local_ipc_version` and `protocol_version` must each **equal** this build's. `>=` would
/// let a future manifest through and have this build report a frame it cannot read, so a
/// producer would pair successfully against the wrong frame. It is a separate function so
/// the rule can be exercised with a modified manifest instead of editing the generated file.
///
/// The manifest states exactly the versions the contract declares and nothing more, so every
/// key it carries is named here: a key this build does not know is refused as unknown, which
/// is what makes a manifest from another contract fail to start this build rather than run
/// against it half-understood.
fn manifest_speaks_this_build(text: &str) -> Result<(), SessionError> {
    // Nothing but the two versions may be stated: a manifest that carries more, a digest
    // above all, is not the manifest this build was compiled against.
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Manifest {
        protocol_version: u32,
        local_ipc_version: u32,
        // Stated by the contract and so required to be present, since an unknown key is refused
        // below. The Device does not read it: the number of operations the contract defines is the
        // generator's business, and the only pairing question here is whether the versions agree.
        #[allow(dead_code)]
        operation_count: u32,
        // The same, for the private reverse host IPC: the reverse binding (`http::reverse_ipc`)
        // pairs on it against the number it read from this manifest at compile time, and the
        // Local frame does not pair on it at all. Named so that this build's manifest is the one
        // it was compiled against, and for nothing else.
        #[allow(dead_code)]
        reverse_ipc_version: u32,
    }
    let manifest: Manifest =
        serde_json::from_str(text).map_err(|_| SessionError::StartupUnavailable)?;
    if manifest.protocol_version != PROTOCOL_VERSION || manifest.local_ipc_version != IPC_VERSION {
        return Err(SessionError::StartupUnavailable);
    }
    Ok(())
}

impl LocalDevice {
    pub fn new() -> Result<Self, SessionError> {
        manifest_speaks_this_build(crate::contract::MANIFEST)?;
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|_| SessionError::StartupUnavailable)?;
        Ok(Self {
            runtime_instance_id: format!("{:032x}", u128::from_be_bytes(nonce)),
        })
    }

    pub fn runtime_instance_id(&self) -> &str {
        &self.runtime_instance_id
    }

    /// Run on dedicated inherited streams. Malformed envelopes close the stream
    /// with a fixed protocol error. A valid envelope gets a correlated result
    /// or rejection. A write/flush failure ends the stream at that operation.
    pub fn serve(&self, mut input: impl Read, output: impl Write) -> Result<(), SessionError> {
        self.serve_frames(
            |_| read_frame(&mut input).map(|frame| frame.map_or(Incoming::Eof, Incoming::Frame)),
            output,
            commands::Commands::default(),
            &|| false,
            None,
            #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
            None,
            None,
        )
    }

    /// The binary's stdio entry point observes host EOF even while a command is active.
    pub fn serve_stdio(&self) -> Result<(), SessionError> {
        use std::sync::atomic::{AtomicBool, Ordering};
        let mcp = Some(Arc::new(mcp::local::LocalMcp::new()?));
        let closed = Arc::new(AtomicBool::new(false));
        let inbox = observation_lane::Inbox::start(Arc::clone(&closed))?;
        let cancelled = || closed.load(Ordering::Acquire);
        let commands = commands::Commands::probe(Arc::clone(&closed), &cancelled);
        let lane = commands
            .has_observation_lane()
            .then(|| Lane::new(Arc::clone(&inbox.wake)));
        #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
        let processes = Some(commands.process_observation(Arc::clone(&inbox.wake)));
        self.serve_frames(
            |timeout| inbox.receive(timeout),
            io::stdout().lock(),
            commands,
            &cancelled,
            lane,
            #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
            processes,
            mcp,
        )
    }

    fn serve_frames(
        &self,
        mut next_frame: impl FnMut(Option<Duration>) -> Result<Incoming, SessionError>,
        mut output: impl Write,
        commands: commands::Commands,
        cancelled: &dyn Fn() -> bool,
        mut lane: Option<Lane>,
        #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))] mut processes: Option<process_observation::Lane>,
        mcp: Option<Arc<mcp::local::LocalMcp>>,
    ) -> Result<(), SessionError> {
        write_frame(&mut output, &self.ready(&commands))
            .map_err(|_| SessionError::StartupUnavailable)?;
        let mut dispatcher = Dispatcher::for_local(commands);

        let result = 'dispatch: loop {
            match next_frame(lane.as_ref().and_then(Lane::timeout)) {
                Ok(Incoming::Frame(frame)) => {
                    let request = match parse_request(&frame) {
                        Ok(request) => request,
                        Err(error) => break Err(report_protocol_error(&mut output, error)),
                    };
                    let file_mutation = request.operation == "exec"
                        && serde_json::from_str::<serde_json::Value>(request.params.get()).is_ok_and(|params| params.get("file_mutation").is_some());
                    let outcome = match self.validate_local_identity(&request) {
                        Err(error) => Some(error.into()),
                        Ok(()) if request.operation == CLOSE => Some(
                            observation_lane::close(&mut dispatcher.commands, &request, frame.len(), self.runtime_instance_id()),
                        ),
                        Ok(()) if request.operation == NEXT => match lane.as_mut() {
                            Some(lane) => {
                                lane.accept(&request, frame.len()).err().map(Outcome::from)
                            }
                            None => Some(
                                files::unsupported("Local terminal observation is unavailable")
                                    .into(),
                            ),
                        },
                        #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
                        Ok(()) if (!file_mutation && request.operation == "exec" || process_observation::handles(&request.operation)) && processes.as_ref().is_some_and(process_observation::Lane::has_processes) => {
                            processes.as_mut().unwrap().accept(self, &request, frame.len()).err().map(Outcome::from)
                        }
                        // A yield addresses an active foreground exec (DV-32).
                        #[cfg(any(target_os = "macos", target_os = "linux"))]
                        Ok(()) if request.operation == "exec.yield" => {
                            Some(dispatcher.dispatch_control(self, &request, cancelled))
                        }
                        #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
                        Ok(()) if (file_mutation || FILE_OPERATIONS.contains(&request.operation.as_str())) && processes.is_some() => {
                            // File operations run off the channel so a large
                            // write cannot hold it. The clone shares the
                            // session's append table: a chunked append begun
                            // from the channel is continued by a worker.
                            let device = self.clone();
                            let directories = dispatcher.directories.clone();
                            let appends = dispatcher.appends.clone();
                            let operation = request.operation.clone();
                            let params = request.params.to_owned();
                            let page = request.page.map(RawValue::to_owned);
                            processes.as_mut().unwrap().enqueue(&request, move |cancelled| {
                                Dispatcher { directories, commands: commands::Commands::default(), appends }
                                    .dispatch(&device, &operation, &params, page.as_deref(), cancelled)
                            }).err().map(Outcome::from)
                        }
                        #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
                        Ok(()) if mcp.is_some() && mcp::OPERATIONS.contains(&request.operation.as_str())
                            && processes.is_some() => {
                            let device = self.clone();
                            let binding = mcp.clone();
                            let frame = frame.clone();
                            processes.as_mut().unwrap().enqueue(&request, move |cancelled| {
                                let request = parse_request(&frame).expect("validated Local request");
                                mcp::local::LocalMcp::dispatch(binding.as_deref(), &device, &request, cancelled)
                            }).err().map(Outcome::from)
                        }
                        Ok(()) if mcp::OPERATIONS.contains(&request.operation.as_str()) => {
                            Some(mcp::local::LocalMcp::dispatch(mcp.as_deref(), self, &request, cancelled))
                        }
                        // Every ordinary frame here carries a verified identity. The
                        // operations that must be located later (`exec`,
                        // `exec.log`) were already served above with their own
                        // fingerprint; what remains needs the projection alone,
                        // or nothing at all for file primitives. Only the
                        // projection is derived here, so a file request's params
                        // are never newly subjected to the exec projection.
                        Ok(()) => Some(match request.subject() {
                            Ok(subject) => dispatcher.dispatch_with_authority(
                                self,
                                &request.operation,
                                request.params,
                                request.page,
                                Some(&request.request_id),
                                Some(&Caller { subject, fingerprint: None }),
                                cancelled,
                            ),
                            Err(fault) => fault.into(),
                        }),
                    };
                    if let Some(outcome) = outcome
                        && self
                            .write_reply(
                                &mut output,
                                &request.request_id,
                                &request.operation,
                                outcome,
                            )
                            .is_err()
                    {
                        break Err(SessionError::ReplyLost);
                    }
                }
                Ok(Incoming::Observation) => (),
                Ok(Incoming::Eof) => {
                    #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
                    if let Some(processes) = processes.as_mut() {
                        processes.stop();
                        while let Some((request_id, operation, outcome)) = processes.ready() {
                            if self.write_reply(&mut output, &request_id, &operation, outcome).is_err() {
                                break 'dispatch Err(SessionError::ReplyLost);
                            }
                        }
                    }
                    break 'dispatch Ok(());
                }
                Err(error) => break Err(report_protocol_error(&mut output, error)),
            }
            if !cancelled()
                && let Some((request_id, outcome)) = lane
                    .as_mut()
                    .and_then(|lane| lane.ready(&mut dispatcher.commands, self.runtime_instance_id()))
                && self
                    .write_reply(&mut output, &request_id, NEXT, outcome)
                    .is_err()
            {
                break Err(SessionError::ReplyLost);
            }
            #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
            if !cancelled()
                && let Some((request_id, operation, outcome)) =
                    processes.as_mut().and_then(process_observation::Lane::ready)
                && self.write_reply(&mut output, &request_id, &operation, outcome).is_err()
            {
                break Err(SessionError::ReplyLost);
            }
        };
        #[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
        drop(processes);
        let commands_finished = dispatcher.commands.finish();
        let commands_finished = mcp.as_deref().is_none_or(mcp::local::LocalMcp::finish) && commands_finished;
        if !commands_finished {
            return Err(SessionError::CleanupUnverified);
        }
        result
    }

    fn write_reply(
        &self,
        output: &mut impl Write,
        request_id: &str,
        operation: &str,
        outcome: Outcome,
    ) -> io::Result<()> {
        write_frame(
            output,
            &Reply {
                runtime_instance_id: &self.runtime_instance_id,
                request_id,
                operation,
                outcome,
            },
        )
    }

    /// The ready frame borrows two things with different owners: this device's
    /// own identity (`&self`) and the interpreter path the command host probed
    /// (`&commands`). On Windows the shell value is a run-time absolute path,
    /// not a constant, so the frame must be allowed to borrow it. Both live for
    /// the whole call, so one lifetime covers both.
    fn ready<'a>(
        &'a self,
        commands: &'a commands::Commands,
    ) -> Ready<'a> {
        let (sandbox, sandbox_reason) = commands.sandbox();
        let (shell, shell_syntax) = commands.shell_facts();
        let directories = directories::discover().into_iter()
            .filter_map(|(name, path)| path.map(|path| (name, path))).collect();
        #[cfg(target_os = "windows")]
        let directories = {
            let mut paths: std::collections::BTreeMap<&str, String> = directories;
            // This binding must never advertise shared system TEMP as {tmp}.
            paths.remove("tmp");
            if let Some(path) = commands.private_tmp() {
                paths.insert("tmp", path.to_owned());
            }
            paths
        };
        Ready {
            kind: "ready",
            // The pairing: a producer compares both numbers for equality before sending anything.

            ipc_version: IPC_VERSION,

            protocol_version: PROTOCOL_VERSION,
            runtime_instance_id: &self.runtime_instance_id,
            runtime_version: env!("CARGO_PKG_VERSION"),
            os: match std::env::consts::OS {
                "darwin" | "macos" => "darwin",
                "windows" => "windows",
                "linux" => "linux",
                _ => "posix",
            },
            arch: std::env::consts::ARCH,
            sandbox,
            sandbox_reason,
            shell,
            shell_syntax,
            terminal_follow: commands.terminal_follow(),
            request_dedupe: false,
            file_stat_hash: true,
            file_create_new: true,
            file_append: true,
            max_frame_bytes: MAX_FRAME_BYTES,
            max_file_bytes: MAX_FILE_BYTES,
            max_file_write_bytes: MAX_FILE_WRITE_BYTES,
            directories,
        }
    }

    fn validate_local_identity(&self, request: &Request<'_>) -> Result<(), Fault> {
        if request.protocol_version != PROTOCOL_VERSION {
            let code = if request.protocol_version < PROTOCOL_VERSION {
                "DEVICE_PROTOCOL_TOO_OLD"
            } else {
                "DEVICE_PROTOCOL_INCOMPATIBLE"
            };
            return Err(Fault::rejected(
                code,
                "Local Device protocol version mismatch",
            ));
        }
        if request.runtime_instance_id != self.runtime_instance_id {
            return Err(Fault::rejected(
                "RUNTIME_INSTANCE_MISMATCH",
                "Local device instance mismatch",
            ));
        }
        Ok(())
    }
}

/// Both transports use these operation handlers after verifying their authority.
pub(crate) struct Dispatcher {
    directories: directory::DirectoryPages,
    commands: commands::Commands,
    /// The chunked appends in progress (DV-52). Cloning it shares the table,
    /// so every dispatcher of one Runtime continues the same appends.
    appends: append::AppendRegistry,
}

impl Dispatcher {
    /// A dispatcher of one request on the public HTTP binding. The host
    /// Runtime hands in its own append table: a `begin` and the `append` that
    /// continues it arrive as separate requests, each with a dispatcher of its
    /// own, and must see the same table.
    pub(crate) fn for_http(appends: append::AppendRegistry) -> Self {
        Self {
            directories: directory::DirectoryPages::http(),
            commands: commands::Commands::default(),
            appends,
        }
    }

    /// The dispatcher of one private Local session, owning the command
    /// stack the session probed. The append table it creates is the
    /// session's, and disappears with it.
    fn for_local(commands: commands::Commands) -> Self {
        Self {
            directories: directory::DirectoryPages::default(),
            commands,
            appends: append::AppendRegistry::default(),
        }
    }

    pub(crate) fn dispatch(
        &mut self,
        device: &LocalDevice,
        operation: &str,
        params: &RawValue,
        page: Option<&RawValue>,
        cancelled: &dyn Fn() -> bool,
    ) -> Outcome {
        // The HTTP binding projects a parsed envelope of its own; this entry
        // serves only operations that need no caller identity.
        self.dispatch_with_authority(device, operation, params, page, None, None, cancelled)
    }

    /// Serve one control request (currently `exec.yield`) from an ordinary
    /// private frame.
    ///
    /// Control is keyed by the verified caller pair — the five-key projection
    /// and the original request fingerprint — never by the foreground or
    /// observation slots. A wrong fingerprint or another context is refused;
    /// a target this caller never opened is reported `not_found` without
    /// claiming anything about it.
    #[cfg_attr(
        not(any(target_os = "macos", target_os = "linux")),
        allow(dead_code)
    )]
    fn dispatch_control(
        &mut self,
        device: &LocalDevice,
        request: &Request<'_>,
        cancelled: &dyn Fn() -> bool,
    ) -> Outcome {
        // Control is located by the projection and the original request id the
        // params name; this frame's own params are never projected, so a yield
        // does not need to decode them as an original exec would.
        let subject = match request.subject() {
            Ok(subject) => subject,
            Err(fault) => return fault.into(),
        };
        let caller = Caller {
            subject,
            fingerprint: None,
        };
        self.dispatch_with_authority(
            device,
            &request.operation,
            request.params,
            request.page,
            Some(&request.request_id),
            Some(&caller),
            cancelled,
        )
    }

    fn dispatch_with_authority(
        &mut self,
        device: &LocalDevice,
        operation: &str,
        params: &RawValue,
        page: Option<&RawValue>,
        local_request_id: Option<&str>,
        caller: Option<&Caller>,
        cancelled: &dyn Fn() -> bool,
    ) -> Outcome {
        match self.execute(device, operation, params, page, local_request_id, caller, cancelled) {
            Ok((result, page)) => Outcome::Completed {
                result,
                result_certainty: Certainty::Known,
                page,
            },
            Err(error) => error.into(),
        }
    }

    fn execute(
        &mut self,
        device: &LocalDevice,
        operation: &str,
        params: &RawValue,
        page: Option<&RawValue>,
        local_request_id: Option<&str>,
        caller: Option<&Caller>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<(Value, Option<directory::PageReply>), Fault> {
        if !params.get().starts_with('{') {
            return Err(files::invalid(
                "Device operation parameters must be an object",
            ));
        }
        // `exec.yield` is control on the private channel only: the public HTTP
        // binding serves it from its own command session and never reaches
        // this entry. A frame here without a verified private caller therefore
        // falls through to the ordinary unsupported answer, exactly as before.
        if operation == "exec.yield"
            && let Some(caller) = caller
        {
            if page.is_some() {
                return Err(files::invalid(
                    "Only Local directory listing allows pagination",
                ));
            }
            let request_id = local_request_id.ok_or_else(|| {
                files::unsupported("Device command is unavailable on this binding")
            })?;
            let result = self.commands.execute(
                device,
                request_id,
                operation,
                params,
                Some(caller),
                cancelled,
            )?;
            return Ok((result, None));
        }
        if operation == "exec"
            && serde_json::from_str::<serde_json::Value>(params.get()).is_ok_and(|params| params.get("file_mutation").is_some())
        {
            if page.is_some() {
                return Err(files::invalid("File mutation does not support pagination"));
            }
            let request: mutation::ExecFileMutation = files::parse(params)?;
            return request.execute().map(|result| (result, None));
        }
        if commands::is_command(operation) {
            if page.is_some() {
                return Err(files::invalid(
                    "Only Local directory listing allows pagination",
                ));
            }
            let request_id = local_request_id.ok_or_else(|| {
                files::unsupported("Device command is unavailable on this binding")
            })?;
            let result = self.commands.execute(
                device,
                request_id,
                operation,
                params,
                caller,
                cancelled,
            )?;
            return Ok((result, None));
        }
        if operation == "capabilities" && caller.is_some() {
            if page.is_some() {
                return Err(files::invalid("Local capabilities do not allow pagination"));
            }
            return self.commands.sandbox_capabilities(params, cancelled).map(|facts| (facts, None));
        }
        if operation == "file.list" {
            return self.directories.list(params, page);
        }
        if page.is_some() {
            return Err(files::invalid(
                "Only Local directory listing allows pagination",
            ));
        }
        let result = match operation {
            "file.stat" => files::stat(params, cancelled),
            "file.read" => files::read(params, cancelled),
            "file.write" => files::write(&self.appends, params, cancelled),
            "search" => scan::search(params, cancelled),
            "glob" => scan::glob(params, cancelled),
            "asset.pack" => asset::pack(&self.appends, params, cancelled),
            "asset.unpack" => asset::unpack(&self.appends, params, cancelled),
            _ => Err(files::unsupported("Device operation is unavailable")),
        }?;
        Ok((result, None))
    }
}

#[derive(Serialize)]
struct Ready<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    ipc_version: u32,
    protocol_version: u32,
    runtime_instance_id: &'a str,
    runtime_version: &'static str,
    os: &'static str,
    arch: &'static str,
    sandbox: &'static str,
    sandbox_reason: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    shell: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    shell_syntax: Option<&'static str>,
    terminal_follow: bool,
    request_dedupe: bool,
    file_stat_hash: bool,
    file_create_new: bool,
    /// The chunked-append mode of `file.write`, `asset.unpack` and
    /// `asset.pack` (DV-52) is served by this binding on every host the
    /// primitives are, so it is declared, never assumed by a caller.
    file_append: bool,
    max_frame_bytes: usize,
    max_file_bytes: usize,
    max_file_write_bytes: usize,
    /// Named directory facts discovered once at startup (DV-02, DV-27).
    /// The contract's `directories` is `{ directory_name: absolute_path }`:
    /// a name that resolved to a real directory carries its stable path, and
    /// a name that did not is absent — never `null` (the contract's
    /// `else` branch is `not required`, and a path is a non-empty string).
    directories: std::collections::BTreeMap<&'static str, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request<'a> {
    protocol_version: u32,
    runtime_instance_id: String,
    request_id: String,
    operation: String,
    // The five-key identity projection every ordinary request copies from its
    // own validated auth context, exactly as the HTTP request carries it. The
    // one frame that is not an ordinary request, `observation.next`, keeps the
    // narrow `local-observation` frame and has no such key, so the member is
    // optional in the struct and `parse_request` decides by operation.
    //
    // It is consumed: `Request::subject()` keys the caller's records by it,
    // and `Request::fingerprint()` (process_observation.rs) digests it into
    // the DV-29 fingerprint that locates a foreground `exec` again.
    #[serde(default, deserialize_with = "files::present")]
    auth_identity: Option<identity::OwnedIdentity>,
    #[serde(borrow)]
    params: &'a RawValue,
    // The Local binding pages file.list without changing the operation params.
    #[serde(borrow, default, deserialize_with = "files::present")]
    page: Option<&'a RawValue>,
}

/// What one ordinary frame proves about its caller, derived only from the
/// verified five-key projection it carries.
///
/// `subject` keys the live foreground record and is present on every frame.
/// `fingerprint` is the DV-29 digest of this original request and exists only
/// for an operation that creates a record and must be located later (`exec`,
/// `exec.log`); a yield is located by the id and fingerprint its own params
/// name, so it needs the subject alone.
///
/// Command serving is a POSIX fact in this binding, so on a host without it
/// there is no caller to derive — the same gate the Shell and process owner
/// already carry.
#[cfg_attr(not(any(target_os = "macos", target_os = "linux")), allow(dead_code))]
pub(crate) struct Caller {
    pub(crate) subject: String,
    pub(crate) fingerprint: Option<String>,
}

#[cfg_attr(not(any(target_os = "macos", target_os = "linux")), allow(dead_code))]
impl Request<'_> {
    /// The caller subject: a stable function of the five-key projection.
    ///
    /// Every ordinary private frame carries one, and it is the whole pairing
    /// key on the identity side — `exec`, `exec.log` and `exec.yield` with the
    /// same projection and the same original request id name the same record.
    /// A rotation that leaves the five keys unchanged keeps this value.
    pub(crate) fn subject(&self) -> Result<String, Fault> {
        self.auth_identity
            .as_ref()
            .map(identity::OwnedIdentity::subject)
            .ok_or_else(|| files::invalid("Local request carries no verified identity"))
    }

    /// The DV-29 fingerprint of this original request, or a refusal.
    ///
    /// Only an operation that must be located later needs it, and locating is
    /// the one thing that requires the original params exactly as the HTTP
    /// binding decodes them: unique names, finite numbers, safe-integer
    /// normalization. A frame whose params are not projectable is refused
    /// before anything is spawned, because it could never be matched to its
    /// own `exec.log` or `exec.yield`.
    pub(crate) fn fingerprint(&self) -> Result<String, Fault> {
        let Some(identity) = self.auth_identity.as_ref() else {
            return Err(files::invalid("Local request carries no verified identity"));
        };
        identity
            .fingerprint(
                self.protocol_version,
                &self.runtime_instance_id,
                &self.request_id,
                &self.operation,
                self.params,
            )
            .map_err(|_| {
                files::invalid("Local request parameters are not strictly decodable")
            })
    }
}

#[derive(Serialize)]
struct Reply<'a> {
    runtime_instance_id: &'a str,
    request_id: &'a str,
    operation: &'a str,
    #[serde(flatten)]
    outcome: Outcome,
}

#[derive(Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum Outcome {
    Completed {
        result: Value,
        result_certainty: Certainty,
        #[serde(skip_serializing_if = "Option::is_none")]
        page: Option<directory::PageReply>,
    },
    Rejected {
        error: WireError,
        result_certainty: Certainty,
    },
    Failed {
        error: WireError,
        result_certainty: Certainty,
    },
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Certainty {
    Known,
    NotExecuted,
    Unknown,
}

#[derive(Serialize)]
pub(crate) struct WireError {
    code: &'static str,
    detail: &'static str,
}

pub(crate) struct Fault {
    error: WireError,
    rejected: bool,
    certainty: Certainty,
}

impl Fault {
    pub(crate) fn code_and_detail(&self) -> (&'static str, &'static str) {
        (self.error.code, self.error.detail)
    }

    /// A rejection: the operation is known NOT to have executed, which is the
    /// one certainty a `rejected` outcome may carry (EX-04). So a code that
    /// says the result is unknown must never be built through this
    /// constructor — use [`Self::failed`] with `maybe_executed`.
    pub(crate) fn rejected(code: &'static str, detail: &'static str) -> Self {
        Self {
            error: WireError { code, detail },
            rejected: true,
            certainty: Certainty::NotExecuted,
        }
    }

    /// A failure. `maybe_executed` states whether the operation may have
    /// run: `true` is `unknown` certainty, `false` is `not_executed`.
    ///
    /// Crate-visible, like [`Self::rejected`], so a binding outside
    /// `local_ipc` can answer a result it cannot know without having to call
    /// it a rejection. `RESULT_UNKNOWN` belongs here with `true`.
    pub(crate) fn failed(
        code: &'static str,
        detail: &'static str,
        maybe_executed: bool,
    ) -> Self {
        let certainty = if maybe_executed {
            Certainty::Unknown
        } else {
            Certainty::NotExecuted
        };
        Self {
            error: WireError { code, detail },
            rejected: false,
            certainty,
        }
    }
}

impl From<Fault> for Outcome {
    fn from(fault: Fault) -> Self {
        let Fault {
            error,
            rejected,
            certainty,
        } = fault;
        if rejected {
            Self::Rejected {
                error,
                result_certainty: certainty,
            }
        } else {
            Self::Failed {
                error,
                result_certainty: certainty,
            }
        }
    }
}

fn parse_request(frame: &[u8]) -> Result<Request<'_>, SessionError> {
    let text = std::str::from_utf8(frame).map_err(|_| SessionError::InvalidFrame)?;
    if !text.trim_ascii_start().starts_with('{') {
        return Err(SessionError::InvalidFrame);
    }
    let request: Request<'_> =
        serde_json::from_str(text).map_err(|_| SessionError::InvalidFrame)?;
    if !valid_id(&request.request_id) || !valid_id(&request.operation) {
        return Err(SessionError::InvalidFrame);
    }
    // The identity is required on every ordinary request and refused on the
    // one frame that is not an ordinary request. `observation.next` keeps the
    // narrow `local-observation` frame, so the branch is on the operation the
    // rest of `serve_frames` already matches.
    // `is_some` rather than a move, so this keeps working if the shared identity
    // type ever stops being `Copy`.
    if matches!(request.operation.as_str(), NEXT | CLOSE) {
        return if request.auth_identity.is_none() && request.page.is_none() {
            Ok(request)
        } else {
            Err(SessionError::InvalidFrame)
        };
    }
    if request.auth_identity.is_some() {
        Ok(request)
    } else {
        Err(SessionError::InvalidFrame)
    }
}

/// The caller has already selected and authenticated the binding. A former
/// Runtime cannot own a resource in this instance, even when the handle matches.
fn check_original_runtime(original: Option<&str>, current: &str) -> Result<(), Fault> {
    match original {
        None => Ok(()),
        Some(id) if !valid_id(id) => Err(files::invalid("Invalid original Runtime identity")),
        Some(id) if id != current => Err(Fault::rejected(
            "RUNTIME_INSTANCE_MISMATCH", "Resource belongs to another Runtime",
        )),
        Some(_) => Ok(()),
    }
}

fn valid_id(value: &str) -> bool {
    !value.is_empty() && !value.contains('\0') && value.chars().nth(MAX_ID_LENGTH).is_none()
}

pub(crate) fn read_frame(input: &mut impl Read) -> Result<Option<Vec<u8>>, SessionError> {
    let mut header = [0; 4];
    loop {
        match input.read(&mut header[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(SessionError::ReadFailed),
        }
    }
    input.read_exact(&mut header[1..]).map_err(read_error)?;
    let length = u32::from_be_bytes(header) as usize;
    if length == 0 {
        return Err(SessionError::InvalidFrame);
    }
    if length > MAX_FRAME_BYTES {
        return Err(SessionError::FrameTooLarge);
    }
    let mut body = vec![0; length];
    input.read_exact(&mut body).map_err(read_error)?;
    Ok(Some(body))
}

fn read_error(error: io::Error) -> SessionError {
    match error.kind() {
        io::ErrorKind::UnexpectedEof => SessionError::InvalidFrame,
        _ => SessionError::ReadFailed,
    }
}

pub(crate) fn write_frame(output: &mut impl Write, value: &impl Serialize) -> io::Result<()> {
    let body = serde_json::to_vec(value).map_err(io::Error::other)?;
    if body.len() > MAX_FRAME_BYTES {
        return Err(io::Error::other("Local reply exceeds the frame limit"));
    }
    output.write_all(&(body.len() as u32).to_be_bytes())?;
    output.write_all(&body)?;
    output.flush()
}

fn report_protocol_error(output: &mut impl Write, error: SessionError) -> SessionError {
    #[derive(Serialize)]
    struct ProtocolError {
        #[serde(rename = "type")]
        kind: &'static str,
        error: WireError,
    }
    let _ = write_frame(
        output,
        &ProtocolError {
            kind: "protocol_error",
            error: WireError {
                code: error.code(),
                detail: error.detail(),
            },
        },
    );
    error
}

#[cfg(test)]
mod frame_tests {
    use super::*;

    const MANIFEST_CURRENT: &str = crate::contract::MANIFEST;

    /// The schema's own `shell_syntax` ceiling is what the Device reads, and the
    /// manifest carries no copy of it.
    ///
    /// This runs on every host: the parse is the same code a Windows command
    /// host would use, so a schema that lost its bound (or a manifest that grew
    /// a duplicate) fails here rather than on a Windows machine.
    ///
    /// @proves DV-21
    #[test]
    fn the_shell_syntax_ceiling_is_read_from_the_generated_schema() {
        assert_eq!(
            shell_syntax_max(),
            Some(512),
            "the schema must declare the syntax ceiling the Device reads"
        );
        // `shell` keeps the shared id bound; only the syntax statement has its own.
        let schema: serde_json::Value = serde_json::from_str(LOCAL_FRAME_SCHEMA).unwrap();
        let shell = &schema["$defs"]["local_ready"]["properties"]["shell"];
        assert_eq!(
            shell["$ref"],
            serde_json::Value::from("device-operations.schema.json#/$defs/id"),
            "shell is still an id, so 256 still applies to the program path"
        );
        // No second copy: the pairing document stays the pairing facts it was.
        let manifest: serde_json::Value = serde_json::from_str(MANIFEST_CURRENT).unwrap();
        assert!(
            manifest.get("shell_syntax_max").is_none(),
            "the ceiling belongs in the schema, not the manifest"
        );
        let mut keys: Vec<&str> = manifest.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["local_ipc_version", "operation_count", "protocol_version", "reverse_ipc_version"],
            "protocol_version, local_ipc_version, reverse_ipc_version, operation_count -- three versions and a count, and no digest"
        );
        assert_eq!(manifest["local_ipc_version"], IPC_VERSION, "the frame matches the current version");
        assert_eq!(manifest["protocol_version"], PROTOCOL_VERSION, "and both are this build's own numbers");
    }

    /// DV-21's real statement is inside the ceiling the schema declares.
    ///
    /// The two numbers come from different places on purpose: the length is
    /// measured from the constant the Device would declare, and the bound is
    /// read from the schema. This test is where they meet, so a schema edit
    /// that shrank the bound below the statement is caught without a Windows
    /// machine.
    ///
    /// @proves DV-21
    #[test]
    fn the_declared_syntax_is_accepted_by_schema_derived_ceiling_but_not_by_the_id_limit() {
        let bound = shell_syntax_max().expect("the schema must declare a usable ceiling");
        let declared = powershell_rules::POWERSHELL_SYNTAX.chars().count();
        assert!(declared <= bound, "the schema must admit DV-21's own statement");
        assert!(
            declared > MAX_ID_LENGTH,
            "and it is longer than the shared id limit, which is why it needed its own"
        );
        // The statement has no NUL, so the only fact that can keep it out of a ready frame is its length.
        assert!(!powershell_rules::POWERSHELL_SYNTAX.contains('\0'));
    }

    /// A schema that does not declare a usable bound yields `None`, never a default.
    ///
    /// @proves DV-21
    #[test]
    fn a_schema_without_a_usable_ceiling_yields_none_rather_than_a_default() {
        for schema in [
            r#"{"$defs":{"local_ready":{"properties":{"shell_syntax":{"$ref":"device-operations.schema.json#/$defs/id"}}}}}"#,
            r#"{"$defs":{"local_ready":{"properties":{"shell_syntax":{"type":"string"}}}}}"#,
            r#"{"$defs":{"local_ready":{"properties":{"shell_syntax":{"type":"string","maxLength":0}}}}}"#,
            r#"{"$defs":{"local_ready":{"properties":{}}}}"#,
            r#"{"$defs":{}}"#,
            r#"{}"#,
            "not json",
        ] {
            assert_eq!(shell_syntax_max_from(schema), None, "{schema}");
        }
        // The ceiling is counted in characters, the unit the schema's `maxLength` uses.
        assert_eq!(
            shell_syntax_max_from(r#"{"$defs":{"local_ready":{"properties":{"shell_syntax":{"type":"string","minLength":1,"maxLength":7}}}}}"#),
            Some(7)
        );
    }

    fn with_version(version: u32) -> String {
        let mut manifest: serde_json::Value = serde_json::from_str(MANIFEST_CURRENT).unwrap();
        manifest["local_ipc_version"] = serde_json::Value::from(version);
        manifest.to_string()
    }

    /// The shipped manifest speaks this build's two versions, and is accepted.
    ///
    /// @proves DV-26
    #[test]
    fn the_shipped_manifest_speaks_this_build_and_is_accepted() {
        manifest_speaks_this_build(MANIFEST_CURRENT)
            .expect("the shipped manifest is the one this build was compiled against");
        let manifest: serde_json::Value = serde_json::from_str(MANIFEST_CURRENT).unwrap();
        assert_eq!(manifest["protocol_version"], PROTOCOL_VERSION);
        assert_eq!(manifest["local_ipc_version"], IPC_VERSION);
    }

    /// Every key the shipped manifest carries is a key this build names, so the shipped manifest
    /// starts this build. The check is by removal as well: a manifest missing a key the contract
    /// states, or carrying one more than it does, is refused. This is what keeps a version added
    /// to the manifest (`reverse_ipc_version` was) from starting every Runtime silently refused
    /// until the struct that reads the manifest names it too.
    ///
    /// @proves DV-26
    #[test]
    fn every_key_of_the_shipped_manifest_is_one_this_build_names() {
        let shipped: serde_json::Value = serde_json::from_str(MANIFEST_CURRENT).unwrap();
        let mut keys: Vec<String> = shipped.as_object().unwrap().keys().cloned().collect();
        keys.sort_unstable();
        assert_eq!(keys, ["local_ipc_version", "operation_count", "protocol_version", "reverse_ipc_version"]);
        for missing in &keys {
            let mut without = shipped.clone();
            without.as_object_mut().unwrap().remove(missing);
            assert!(
                manifest_speaks_this_build(&without.to_string()).is_err(),
                "a manifest without {missing} was accepted"
            );
        }
        // A key the contract does not state is not this build's manifest, whatever it says.
        let mut extra = shipped.clone();
        extra["reverse_ipc_version_next"] = serde_json::Value::from(4);
        assert!(manifest_speaks_this_build(&extra.to_string()).is_err());
        // And the reverse binding's number is the manifest's, read once: the Local frame does not
        // pair on it, but the reverse binding's constant is this same key.
        assert_eq!(shipped["reverse_ipc_version"], crate::contract::REVERSE_IPC_VERSION);
    }

    /// Pairing is the version and nothing else, so a manifest that speaks another
    /// version is refused at startup: a lower one as too old to read, a higher one
    /// because this build cannot know what it says. `>=` would have accepted the higher.
    ///
    /// @proves DV-26
    #[test]
    fn a_manifest_speaking_another_version_is_refused_not_downgraded() {
        for version in [IPC_VERSION - 1, IPC_VERSION + 1, u32::MAX] {
            assert!(
                manifest_speaks_this_build(&with_version(version)).is_err(),
                "manifest with local_ipc_version {version} was accepted"
            );
        }
        // Each version is checked on its own: the other one being right does not carry it.
        assert!(manifest_speaks_this_build(&with_version(IPC_VERSION + 1)).is_err());
        let mut wrong_protocol: serde_json::Value = serde_json::from_str(MANIFEST_CURRENT).unwrap();
        wrong_protocol["protocol_version"] = serde_json::Value::from(PROTOCOL_VERSION + 1);
        assert!(manifest_speaks_this_build(&wrong_protocol.to_string()).is_err());
    }

    /// A manifest that carries a digest is refused at startup. Pairing is the
    /// version alone; a digest beside it would be a second authority for one
    /// decision, and the one this protocol has retired.
    ///
    /// @proves DV-26
    #[test]
    fn a_manifest_that_carries_a_digest_is_refused() {
        let mut frame: serde_json::Value = serde_json::from_str(MANIFEST_CURRENT).unwrap();
        frame["local_frame_digest"] = serde_json::Value::from("0".repeat(64));
        assert!(manifest_speaks_this_build(&frame.to_string()).is_err());
        let mut contract: serde_json::Value = serde_json::from_str(MANIFEST_CURRENT).unwrap();
        contract["contract_digest"] = serde_json::Value::from("a".repeat(64));
        assert!(manifest_speaks_this_build(&contract.to_string()).is_err());
    }
}
