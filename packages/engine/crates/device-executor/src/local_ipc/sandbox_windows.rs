//! DV-09, DV-11, DV-13, DV-41: Windows command write restriction.

use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU8, Ordering},
    time::{Duration, Instant},
};

use anywhere_device_job_windows::{self as job, PreparedSandbox, Program};

use super::Policy;
use crate::local_ipc::{Fault, files};

/// The producer's complete DV-41 claim; reused by both Device bindings.
pub(crate) const MECHANISM: &str = "windows-acl-write";

pub(crate) fn features(kind: &str) -> Option<serde_json::Value> {
    (kind == MECHANISM).then(|| serde_json::json!({
        "read_deny": false,
        "write_deny": false,
        "multiple_write_roots": true,
        "enforcement": "partial",
    }))
}

const NOT_TESTED: u8 = 0;
const VERIFIED: u8 = 1;
const FAILED: u8 = 2;
const NO_SANDBOX: &str =
    "The Local sandbox mechanism is unavailable for the requested command policy";

#[derive(Default)]
pub(in crate::local_ipc) struct Sandbox {
    status: AtomicU8,
    private_tmp: Option<PathBuf>,
}

pub(in crate::local_ipc) enum Scope {
    Bare,
    Restricted(Vec<PathBuf>),
}

impl Policy {
    /// The Windows backend does not support read isolation or written-subtree
    /// exclusions. Scope comes only from the caller's current write allowance.
    pub(in crate::local_ipc) fn windows_scope(
        self,
        root: &str,
        allow_restricted: bool,
    ) -> Result<Scope, Fault> {
        if !self.apply_sandbox {
            if self.outside_sandbox || self.sandbox_paths.is_some() {
                return Err(files::invalid("Sandbox policy requires apply_sandbox"));
            }
            return Ok(Scope::Bare);
        }
        if !allow_restricted {
            return Err(files::unsupported(NO_SANDBOX));
        }
        let paths = self.sandbox_paths.unwrap_or_default();
        // DV-41: the Windows command backend does not apply read denials.
        drop(paths.read_denied);
        if !paths.write_denied.is_empty() {
            return Err(files::unsupported(
                "Windows command sandbox does not support write_denied paths",
            ));
        }
        if self.outside_sandbox {
            // An approved unconstrained launch is explicitly encoded without a
            // sandbox policy; never turn contradictory restricted input into it.
            return Err(files::invalid(
                "Unrestricted Windows commands must not request a sandbox",
            ));
        }
        let writable = paths
            .writable
            .iter()
            .map(|path| {
                // DV-41: `*` asks for the whole host to be writable. That is a
                // policy refusal and not a malformed element, so the answer is
                // the POSIX `profile`'s own — `PERMISSION_DENIED`, before launch
                // — and the code is the same on every host because the request
                // is the same: no backend grants host root write, and a caller
                // must not have to read the OS to learn that. An element that
                // is merely not a usable path stays `INVALID_ARGUMENT`, through
                // `files::target` below.
                if path == "*" {
                    return Err(Fault::rejected(
                        "PERMISSION_DENIED",
                        "A restricted command cannot grant the host root for writing",
                    ));
                }
                // A single dot names the declared root. Preserve the root's
                // spelling so native validation still sees every component.
                let path = if path == "." { root } else { path };
                files::target(root, path)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Scope::Restricted(writable))
    }
}

impl Sandbox {
    pub(in crate::local_ipc) fn new(environment: &mut Vec<(String, String)>) -> Self {
        let private_tmp = make_private_temp().ok();
        if let Some(path) = private_tmp.as_ref().and_then(|path| path.to_str()) {
            for (name, value) in environment.iter_mut() {
                if name.eq_ignore_ascii_case("TEMP") || name.eq_ignore_ascii_case("TMP") {
                    *value = path.to_owned();
                }
            }
        }
        Self {
            status: AtomicU8::new(NOT_TESTED),
            private_tmp,
        }
    }

    pub(in crate::local_ipc) fn private_tmp(&self) -> Option<&str> {
        self.private_tmp.as_ref().and_then(|path| path.to_str())
    }

    pub(in crate::local_ipc) fn verified(&self) -> bool {
        self.status.load(Ordering::Acquire) == VERIFIED
    }

    pub(in crate::local_ipc) fn fact(&self) -> (&'static str, &'static str) {
        match self.status.load(Ordering::Acquire) {
            VERIFIED => (
                MECHANISM,
                "Windows write-restricted token and Job launch verified",
            ),
            FAILED => ("none", "Windows write-restricted token probe failed"),
            _ => (
                "none",
                "Windows write-restricted token has not been verified",
            ),
        }
    }

    pub(in crate::local_ipc) fn probe(
        &self,
        environment: &[(String, String)],
        cancelled: &dyn Fn() -> bool,
    ) {
        if cancelled() {
            return;
        }
        let verified = self.private_tmp().is_some() && restricted_probe(environment, cancelled);
        if !cancelled() {
            self.status
                .store(if verified { VERIFIED } else { FAILED }, Ordering::Release);
        }
    }
}

fn make_private_temp() -> Result<PathBuf, ()> {
    for _ in 0..8 {
        let mut nonce = [0u8; 16];
        getrandom::fill(&mut nonce).map_err(|_| ())?;
        let name = format!(
            "anywhere-device-tmp-{}",
            format_args!("{:032x}", u128::from_le_bytes(nonce))
        );
        let path = std::env::temp_dir().join(name);
        match job::create_private_directory(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(_) => return Err(()),
        }
    }
    Err(())
}

fn restricted_probe(environment: &[(String, String)], cancelled: &dyn Fn() -> bool) -> bool {
    let Some(system_root) = environment
        .iter()
        .find_map(|(name, value)| name.eq_ignore_ascii_case("SYSTEMROOT").then_some(value))
    else {
        return false;
    };
    let work = Path::new(system_root).join("System32");
    let cmd = work.join("cmd.exe");
    let program = Program {
        program: &cmd,
        directory: &work,
        arguments: vec![
            "cmd.exe".to_owned(),
            "/d".to_owned(),
            "/c".to_owned(),
            "exit 0".to_owned(),
        ],
        environment: environment.to_vec(),
    };
    let Ok(scope) = PreparedSandbox::prepare(&[], &[]) else {
        return false;
    };
    if cancelled() {
        return false;
    }
    let Ok(started) = scope.launch(&program) else {
        return false;
    };
    let deadline = Instant::now() + Duration::from_secs(3);
    while !started.tree.leader_exited() {
        if cancelled() || Instant::now() >= deadline {
            let _ = started.tree.terminate(Duration::from_secs(2));
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    started.tree.exit_code() == Some(0) && started.tree.tree_gone().unwrap_or(false)
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        if let Some(path) = &self.private_tmp {
            let _ = std::fs::remove_dir(path);
        }
    }
}
/// The common launch for foreground and background commands. The same
/// response keeps certainty=not_executed when ACL preparation or spawn fails.
pub(in crate::local_ipc) fn launch(
    program: &Program<'_>,
    scope: Scope,
    recheck: &dyn Fn() -> Result<(), Fault>,
    cancelled: &dyn Fn() -> bool,
) -> Result<job::Started, Fault> {
    let before_effect = || {
        recheck()?;
        if cancelled() {
            return Err(Fault::rejected(
                "DEVICE_UNAVAILABLE",
                "Local command was cancelled",
            ));
        }
        Ok(())
    };
    let error = || Fault::rejected("DEVICE_UNAVAILABLE", "Local command could not start");
    program.validate().map_err(|_| error())?;
    before_effect()?;
    match scope {
        Scope::Bare => job::launch(program).map_err(|_| error()),
        Scope::Restricted(writable) => {
            let installation = std::env::current_exe().map_err(|_| error())?;
            let protected = protected_paths(&installation, program)?;
            let pending = match job::sandbox_account::stage_configured_command(
                program, &writable, &protected,
            ).map_err(sandbox_preparation_error)? {
                Some(pending) => pending,
                None => {
                    let prepared = PreparedSandbox::prepare(&writable, &protected).map_err(sandbox_preparation_error)?;
                    before_effect()?;
                    prepared.stage_command(program).map_err(|_| error())?
                }
            };
            before_effect()?;
            pending.start().map_err(|_| error())
        }
    }
}

fn protected_paths<'a>(device: &'a Path, program: &Program<'a>) -> Result<[&'a Path; 2], Fault> {
    let error = || Fault::rejected("DEVICE_UNAVAILABLE", "Local command could not start");
    Ok([device.parent().ok_or_else(error)?, program.program.parent().ok_or_else(error)?])
}

fn prepare(program: &Program<'_>, writable: &[PathBuf]) -> Result<PreparedSandbox, Fault> {
    let device = std::env::current_exe().map_err(|_| Fault::rejected("DEVICE_UNAVAILABLE", "Local command could not start"))?;
    PreparedSandbox::prepare(writable, &protected_paths(&device, program)?).map_err(sandbox_preparation_error)
}

fn sandbox_preparation_error(error: job::LaunchError) -> Fault {
    let detail = match error.step() {
        "sandbox_invalid_root" => "Windows writable roots must be local NTFS directories with no reparse points or ambiguous components",
        "sandbox_protected_root_overlap" => "Windows writable root overlaps a protected installation directory",
        "sandbox_account_provisioning_incomplete" => "Windows sandbox account provisioning is incomplete",
        "sandbox_account_identity_mismatch" => "Windows sandbox account identity no longer matches the enrolled account",
        "sandbox_account_start_probe" => "The registered Windows sandbox account could not start its Device worker",
        "sandbox_navigation_owner_open" | "sandbox_navigation_worker_open"
        | "sandbox_navigation_update_open" | "sandbox_worker_direct_dacl" => {
            "Windows could not prepare directory traversal for the enrolled sandbox account"
        }
        _ => "Windows could not prepare the requested sandbox write roots or token",
    };
    Fault::rejected("PERMISSION_DENIED", detail)
}

pub(in crate::local_ipc) fn launch_terminal(
    program: &Program<'_>, scope: Scope, cols: u16, rows: u16,
    recheck: &dyn Fn() -> Result<(), Fault>, cancelled: &dyn Fn() -> bool,
) -> Result<job::Terminal, Fault> {
    program.validate().map_err(|_| files::invalid("Invalid Local terminal program"))?;
    recheck()?;
    if cancelled() { return Err(Fault::rejected("DEVICE_UNAVAILABLE", "Local terminal was cancelled")); }
    let prepared = match scope {
        Scope::Bare => None,
        Scope::Restricted(writable) => {
            let device = std::env::current_exe().map_err(|_| Fault::rejected("DEVICE_UNAVAILABLE", "Local terminal setup is unavailable"))?;
            let protected = protected_paths(&device, program)?;
            if let Some(pending) = job::sandbox_account::stage_configured_terminal(program, &writable, &protected, cols, rows)
                .map_err(sandbox_preparation_error)? {
                recheck()?;
                if cancelled() {
                    return Err(Fault::rejected("DEVICE_UNAVAILABLE", "Local terminal was cancelled"));
                }
                return pending.start().map_err(|_| Fault::rejected("DEVICE_UNAVAILABLE", "Local terminal setup is unavailable"));
            }
            Some(prepare(program, &writable)?)
        }
    };
    recheck()?;
    if cancelled() { return Err(Fault::rejected("DEVICE_UNAVAILABLE", "Local terminal was cancelled")); }
    let result = match prepared {
        Some(prepared) => prepared.launch_terminal(program, cols, rows),
        None => job::conpty::launch(program, cols, rows),
    };
    result.map_err(|_| Fault::rejected("DEVICE_UNAVAILABLE", "Local terminal setup is unavailable"))
}
