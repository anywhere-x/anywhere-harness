//! Linux Bubblewrap boundary for the Local command sandbox (DV-09, DV-10,
//! DV-13).
//!
//! This file is the Rust restatement of `3cf781d2:packages/device-runtime/
//! src/native-sandbox.ts` (`bubblewrapLaunch`, `probeBubblewrap`,
//! `trustedSystemExecutable`, `seccompFilter`, `linuxArgs`, `readMask`) and of
//! the two reviewed candidates. Native Linux acceptance is recorded in
//! `semantic/issues/Q-0068.md` (「Linux Bubblewrap 既有证据」).
//!
//! What lives here, and what deliberately does not:
//!
//! * **Fixed trusted Bubblewrap lookup** ([`trusted_bwrap`]): three absolute
//!   system paths, never `PATH`, never a request-influenced path. The file and
//!   every ancestor up to `/` must be root-owned and not group/world-writable.
//! * **A typed request** ([`Request`], [`Paths`], [`HostRoots`]) in place of
//!   loosely typed params. Nothing in it is a stringly-typed switch.
//! * **The mount plan** ([`plan`]): read-only host root plus explicit writable
//!   binds, then the write denials, then the read masks, then `--chdir`. The
//!   order is the reviewed two-phase order and is load-bearing (see
//!   [`mount_args`]).
//! * **The seccomp program** ([`seccomp_bytes`]): the baseline cBPF, byte for
//!   byte.
//! * **Capability evidence** ([`Evidence`], [`classify`]): "this binary
//!   cannot" and "this host will not" are different facts and are never
//!   reported as each other. [`required_flags_present`] reads a `--help`
//!   text; the shipped host measures with a real launch instead, so that
//!   decoder is kept for the tests that pin the option rule.
//!
//! The real launch that consumes this policy is the three-stage launcher in
//! `launch.rs` (`launch::sandbox_linux::Plan`), reached from `sandbox.rs` and
//! `shell_linux_probe.rs`; the module declares no `mod` line of its own, and
//! `local_ipc.rs` reaches it through `launch`. It touches no `super::` item,
//! so the policy stays independent of the launcher's interface.
//!
//! **No fallback.** Every failure in this file is a refusal that names no
//! caller path. There is no branch that yields an unsandboxed launch, no
//! "retry without the sandbox", and no environment variable or request field
//! that relaxes a check. A host that cannot apply the boundary reports `none`
//! with a reason (DV-09).
//!
//! Nothing here opens a socket, reads a credential, or changes host state:
//! the plan never creates a mount point, a placeholder, or a file.

#![forbid(unsafe_code)]
// Linux is where this policy is consumed: `sandbox::Policy::linux_plan`, the
// three-stage launcher (`launch_linux`) and `shell_linux_probe` all reach it,
// so on Linux the module gets the ordinary dead-code check. The macOS build
// host compiles it only so its policy tests run there instead of being
// skipped; nothing on that host calls it but the tests, and the allowance
// says exactly that and nothing more.
#![cfg_attr(not(target_os = "linux"), allow(dead_code, reason = "policy tests run on the macOS build host; only Linux consumes the plan"))]

use std::{
    ffi::OsString,
    fs,
    path::{Component, Path, PathBuf},
};

/// The only locations a Bubblewrap binary is accepted from. Never `PATH`.
pub const BWRAP_PATHS: [&str; 3] = ["/usr/bin/bwrap", "/bin/bwrap", "/usr/local/bin/bwrap"];

/// This backend never grants write access to the host root. It is a constant,
/// not a parameter: there is no call site that could pass `false`.
pub const FORBID_HOST_ROOT_WRITE: bool = true;

/// Every option the plan and the namespace hardening need. The `--help`
/// decoder below is the one reader — it is `cfg(test)` because the shipped
/// host reports its fact from a real launch (`shell_linux_probe::measure`),
/// never from `--help` text — so the list is bounded to the tests that use it.
#[cfg(test)]
pub const REQUIRED_FLAGS: [&str; 14] = [
    "--unshare-user",
    "--disable-userns",
    "--unshare-pid",
    "--unshare-ipc",
    "--cap-drop",
    "--seccomp",
    "--perms",
    "--remount-ro",
    "--dev",
    "--proc",
    "--bind",
    "--ro-bind",
    "--tmpfs",
    "--chdir",
];

/// The caller's path lists are bounded before anything is resolved (the
/// shared `MAX_PATHS`). The host's own protected roots are bounded here
/// instead: they do not travel in the request, so they cannot be used to
/// push the plan past the argv budget without also being a host bug.
pub const MAX_HOST_ROOTS: usize = 128;

/// The ceiling on the serialized plan, the same figure the reviewed slice
/// chose for the argv it hands to the stage-1 launcher.
pub const MAX_PLAN_BYTES: usize = 96 * 1024;

const MAX_PATHS: usize = 128;
/// Depth bound for the walk up to the first existing ancestor. It is a loop
/// guard, not a policy number.
const MAX_OBSERVE_DEPTH: usize = 64;

/// Reasons are `&'static str` because the wire carries static detail text and
/// a fault must never echo a caller-supplied path.
pub const REASON_NO_TRUSTED: &str =
    "No trusted Bubblewrap executable is installed at a fixed system path";
pub const REASON_OPTION: &str =
    "The installed Bubblewrap does not accept a required sandbox option";
pub const REASON_ABI: &str = "This host architecture has no verified Bubblewrap seccomp profile";
pub const REASON_HOST_POLICY: &str =
    "Host policy refuses unprivileged user namespaces, so the Local sandbox cannot start";
pub const REASON_OTHER: &str = "Bubblewrap could not start a restricted process on this host";
pub const REASON_LAUNCHER_HIDDEN: &str =
    "The sandbox boundary would hide the Device launcher itself";

// ---------------------------------------------------------------------------
// Typed request
// ---------------------------------------------------------------------------

/// The wire error code of a refusal. Kept as an enum, not a string, so the
/// launch seam can map it to the shared `Fault` with one `match` and cannot
/// miss a variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Code {
    InvalidArgument,
    PermissionDenied,
    PathNotFound,
    NotADirectory,
    Unsupported,
    Unavailable,
    ResourceExhausted,
}

impl Code {
    /// The v11 code text. This is the only place the spelling exists.
    pub fn wire(self) -> &'static str {
        match self {
            Self::InvalidArgument => "INVALID_ARGUMENT",
            Self::PermissionDenied => "PERMISSION_DENIED",
            Self::PathNotFound => "PATH_NOT_FOUND",
            Self::NotADirectory => "NOT_A_DIRECTORY",
            Self::Unsupported => "DEVICE_UNSUPPORTED",
            Self::Unavailable => "DEVICE_UNAVAILABLE",
            Self::ResourceExhausted => "RESOURCE_EXHAUSTED",
        }
    }
}

/// One refusal. Every refusal in this module is a **rejection** with
/// `not_executed` certainty: nothing has been spawned when the plan is built.
/// The detail never names a caller path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: Code,
    pub detail: &'static str,
}

impl Refusal {
    const fn new(code: Code, detail: &'static str) -> Self {
        Self { code, detail }
    }

    /// `true` for a rejection (deterministic, nothing executed). There is no
    /// "failed" refusal here: building a plan performs no mutation. The
    /// property is stated for the tests that pin it; no production branch
    /// reads it (a refusal is always a rejection).
    #[cfg(test)]
    pub const fn rejected(self) -> bool {
        true
    }
}

/// How the request treats the sandbox. Parsed from the policy by the launch
/// seam; the three cases are the only ones the baseline distinguishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Apply {
    /// `apply_sandbox: false`. No boundary. The mechanism is not consulted.
    Never,
    /// `apply_sandbox: true, outside_sandbox: false`: the restricted sandbox.
    Restricted,
    /// `apply_sandbox: true, outside_sandbox: true`: the caller was granted
    /// the escape (DV-12). Not the restricted sandbox.
    Escaped,
}

/// The request's own boundary, in wire order. Only the literal `*` is a
/// pattern; it is the whole entry and is kept as the string so that `*` and
/// a literal path named `*` are not conflated by a premature parse.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Paths {
    pub writable: Vec<String>,
    pub write_denied: Vec<String>,
    pub read_denied: Vec<String>,
}

/// The host's own protected trees. They are **not** a protocol field: never
/// read from `params`, never echoed back, and refused unless the request
/// really asks for the restricted sandbox. They deny reading as well as
/// writing and the caller cannot talk them away.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostRoots {
    /// Absolute, already-resolved host trees, applied as read **and** write
    /// denials (`sandbox_denials` in the shared Shell).
    pub denied: Vec<PathBuf>,
}

/// Everything one plan is built from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    /// Absolute device root that relative policy paths resolve against.
    pub root: PathBuf,
    /// The canonical working directory, resolved by the caller before the
    /// policy is interpreted, so `--chdir` has exactly one answer.
    pub cwd: PathBuf,
    pub apply: Apply,
    pub paths: Paths,
    pub host: HostRoots,
    /// The Device's own executable, which Bubblewrap execs *inside* the
    /// sandbox. A boundary that would hide it must refuse, not look like a
    /// missing command.
    pub launcher: PathBuf,
}

// ---------------------------------------------------------------------------
// Plan
// ---------------------------------------------------------------------------

/// How one policy path is expressed in the mount plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mask {
    /// `--bind p p`: writable overlay of a real host path.
    Bind,
    /// `--ro-bind p p`: visible, not writable.
    ReadOnly,
    /// `--perms 000 --tmpfs p --remount-ro p`: a directory whose contents
    /// are invisible.
    HideDirectory,
    /// `--ro-bind /dev/null p`: a file whose contents are invisible.
    HideFile,
}

/// The complete Bubblewrap invocation for one restricted launch, minus the
/// two things only the launching process may add: `--seccomp <fd>` and
/// `-- <launcher> ...`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    /// Trusted absolute Bubblewrap binary, never a name resolved via `PATH`.
    pub program: PathBuf,
    /// Identity of the binary at verification time. A changed binary has a
    /// different identity; the seam that caches a probe result keys on this.
    pub identity: String,
    /// Namespace flags, ordered mounts, `--chdir`.
    pub args: Vec<OsString>,
    /// The cBPF program for this host ABI, to be sealed into a memfd by the
    /// process that execs Bubblewrap. It travels as **data**, never as a
    /// descriptor: the parent holds nothing for a sibling child to inherit.
    pub seccomp: Vec<u8>,
}

impl Plan {
    /// Bytes the plan occupies once serialized into the stage-1 argument.
    /// The seccomp program is counted at two characters per byte (hex).
    pub fn argv_bytes(&self) -> usize {
        self.args
            .iter()
            .map(|arg| arg.as_os_str().len())
            .sum::<usize>()
            .saturating_add(self.program.as_os_str().len())
            .saturating_add(self.seccomp.len().saturating_mul(2))
    }

    pub fn within_argv_budget(&self) -> bool {
        self.argv_bytes() <= MAX_PLAN_BYTES
    }
}

/// The one entry point of the policy: a request becomes a plan, or a refusal.
///
/// Order of the checks is the baseline's order, because the order decides
/// which of two applicable refusals the caller sees. Each is documented at
/// its line. `None` means "no boundary was requested": the caller launches
/// plainly and must not consult the sandbox mechanism at all (DV-09).
///
/// The mechanism is looked up here, from the fixed system paths, and nowhere
/// else: there is no parameter through which a caller could supply a
/// Bubblewrap, so a plan cannot be built on an unverified binary.
pub fn plan(request: &Request) -> Result<Option<Plan>, Refusal> {
    if !admit(request)? {
        return Ok(None);
    }
    // 4. The mechanism, verified: no trusted binary, no plan. Each half of
    //    it is its own refusal, and neither has a fallback.
    plan_with(request, (trusted_bwrap(), host_abi()))
}

/// Steps 1–3: the request's own shape, checked before any mechanism is
/// consulted and before any filesystem work. `Ok(false)` means "no boundary
/// was requested", which is an answer, not an error.
fn admit(request: &Request) -> Result<bool, Refusal> {
    // 1. No boundary. A host root or a boundary beside it is meaningless
    //    without the sandbox, so it is refused rather than silently dropped:
    //    dropping it would publish the protected tree as unprotected.
    if request.apply == Apply::Never {
        if !request.paths.writable.is_empty()
            || !request.paths.write_denied.is_empty()
            || !request.paths.read_denied.is_empty()
            || !request.host.denied.is_empty()
        {
            return Err(Refusal::new(
                Code::InvalidArgument,
                "Sandbox policy requires apply_sandbox",
            ));
        }
        return Ok(false);
    }
    // 2. An escape is not the restricted sandbox, so a host root has nothing
    //    to attach to. The caller that means the restricted sandbox passes
    //    the roots; one that means the escape passes none.
    if request.apply == Apply::Escaped && !request.host.denied.is_empty() {
        return Err(Refusal::new(
            Code::InvalidArgument,
            "Host sandbox denials require the restricted sandbox policy",
        ));
    }
    // 3. Cost bound, before any filesystem work. The host's own roots are
    //    bounded here rather than in `MAX_PATHS`: they do not travel in the
    //    request, so a caller cannot use them to reach the budget.
    if request
        .paths
        .writable
        .len()
        .saturating_add(request.paths.write_denied.len())
        .saturating_add(request.paths.read_denied.len())
        > MAX_PATHS
        || request.host.denied.len() > MAX_HOST_ROOTS
    {
        return Err(Refusal::new(
            Code::ResourceExhausted,
            "Too many Local sandbox paths",
        ));
    }
    Ok(true)
}

/// Steps 4–17 with the mechanism supplied as a fact. Everything after the
/// lookup is pure path logic and runs on every host; only the lookup itself
/// is a host fact. [`plan`] is the only producer of a `Some` mechanism.
///
/// Each half of `mechanism` is independently absent, and each absence is its
/// own refusal with the same reason [`plan`] reports, so a test that passes
/// `None` exercises the real refusal rather than a test-only shortcut.
fn plan_with(
    request: &Request,
    mechanism: (Option<TrustedExecutable>, Option<&'static Abi>),
) -> Result<Option<Plan>, Refusal> {
    if !admit(request)? {
        return Ok(None);
    }
    let (program, identity) = mechanism
        .0
        .map(|trusted| (trusted.path, trusted.identity))
        .ok_or(Refusal::new(Code::Unsupported, REASON_NO_TRUSTED))?;
    let abi = mechanism
        .1
        .ok_or(Refusal::new(Code::Unsupported, REASON_ABI))?;
    // 5. Root and cwd must be absolute device paths.
    if !request.root.is_absolute() || !request.cwd.is_absolute() {
        return Err(Refusal::new(
            Code::InvalidArgument,
            "The sandbox root and working directory must be absolute device paths",
        ));
    }
    // 6. A restricted request without a write boundary is refused, not
    //    silently narrowed to a read-only whole host.
    if request.apply == Apply::Restricted && request.paths.writable.is_empty() {
        return Err(Refusal::new(
            Code::PermissionDenied,
            "Explicit write boundaries are required",
        ));
    }
    // 7. Only the literal `*` is understood. Anything else pattern-like is
    //    refused rather than approximated (DV-13).
    for item in request
        .paths
        .writable
        .iter()
        .chain(&request.paths.write_denied)
        .chain(&request.paths.read_denied)
    {
        if glob_like(item) {
            return Err(Refusal::new(
                Code::InvalidArgument,
                "Only the literal * is understood in a sandbox path",
            ));
        }
    }
    for root in &request.host.denied {
        if !root.is_absolute() {
            // The fault names no path: the tree is the host's business.
            return Err(Refusal::new(
                Code::InvalidArgument,
                "A host sandbox denial must be an absolute device path",
            ));
        }
    }

    // 8. The working directory must exist and be a directory. `--chdir`
    //    takes this one canonical answer.
    let cwd = observe(&request.cwd)?;
    if cwd.exists != Some(true) {
        return Err(Refusal::new(
            Code::PathNotFound,
            "The sandbox working directory is unavailable",
        ));
    }

    let allow = resolve_all(&request.root, &request.paths.writable)?;
    let no_write = resolve_all(&request.root, &request.paths.write_denied)?;
    let mut no_read = resolve_all(&request.root, &request.paths.read_denied)?;
    // 9. Host roots are absolute and already resolved by the host, so they
    //    are not read relative to the request root. They deny reading too.
    for root in &request.host.denied {
        no_read.push(observe(root)?);
    }
    let denies_read: Vec<PathBuf> = no_read.iter().map(|entry| entry.real.clone()).collect();
    // 10. A read-denied `*`, or a working directory inside a read denial,
    //     refuses the whole request.
    if request.paths.read_denied.iter().any(|item| item == "*")
        || denies_read.iter().any(|denied| contains(denied, &cwd.real))
    {
        return Err(Refusal::new(
            Code::PermissionDenied,
            "The command working directory is read-denied by the sandbox",
        ));
    }

    let deny_all_writes = request.paths.write_denied.iter().any(|item| item == "*")
        || no_write.iter().any(|entry| entry.real == Path::new("/"));
    let requested_root_write = request.apply == Apply::Escaped
        || request.paths.writable.iter().any(|item| item == "*")
        || allow.iter().any(|entry| entry.real == Path::new("/"));
    // 11. Host root write is never granted by this backend.
    if FORBID_HOST_ROOT_WRITE && requested_root_write {
        return Err(Refusal::new(
            Code::PermissionDenied,
            "This Device Runtime cannot grant host root write access",
        ));
    }
    let writable_root = !deny_all_writes && requested_root_write;

    let denies_write: Vec<PathBuf> = no_write
        .iter()
        .map(|entry| entry.real.clone())
        .chain(denies_read.iter().cloned())
        .collect();

    // 12. Denials beat grants: a writable entry under a denied root is not
    //     mounted writable at all. An absent writable entry is skipped: the
    //     read-only root already denies it and creating it is not our job.
    let writable_mounts: Vec<PathBuf> = if deny_all_writes || writable_root {
        Vec::new()
    } else {
        allow
            .iter()
            .filter(|entry| entry.exists == Some(true))
            .filter(|entry| {
                !denies_write
                    .iter()
                    .any(|denied| contains(denied, &entry.real))
            })
            .map(|entry| entry.real.clone())
            .collect()
    };
    let writable_ancestors: Vec<PathBuf> = if writable_root {
        vec![PathBuf::from("/")]
    } else {
        writable_mounts.clone()
    };

    let mut mounts: Vec<(Mask, PathBuf)> = Vec::new();
    for target in &writable_mounts {
        mounts.push((Mask::Bind, target.clone()));
    }
    // 13. An absent denied path gets no placeholder on the host. Instead its
    //     nearest existing ancestor is shadowed read-only, but only where
    //     that would actually tighten something: inside a writable area, and
    //     not already denied. This is what makes a not-yet-existing denied
    //     path unobtainable rather than merely unwritable.
    for entry in no_write.iter().chain(&no_read) {
        // Only an absent path needs its ancestor shadowed. `is_some` is
        // "the path exists", whatever kind it is.
        if entry.exists.is_some() {
            continue;
        }
        if !writable_ancestors
            .iter()
            .any(|root| contains(root, &entry.ancestor))
        {
            continue;
        }
        if denies_write
            .iter()
            .any(|denied| contains(denied, &entry.ancestor))
        {
            continue;
        }
        if entry.ancestor == Path::new("/") {
            // Refuse, never remount the whole host root for one path.
            return Err(Refusal::new(
                Code::Unavailable,
                "A missing denied path would require remounting the whole host root",
            ));
        }
        push_unique(&mut mounts, Mask::ReadOnly, &entry.ancestor);
    }
    // 14. Read masks for every existing read denial not already hidden by an
    //     enclosing denial. A directory becomes an empty mode-000 tmpfs; a
    //     non-directory is replaced by `/dev/null`.
    for entry in &no_read {
        let Some(is_dir) = entry.exists else { continue };
        if denies_read
            .iter()
            .any(|denied| denied != &entry.real && contains(denied, &entry.real))
        {
            continue;
        }
        push_unique(
            &mut mounts,
            if is_dir {
                Mask::HideDirectory
            } else {
                Mask::HideFile
            },
            &entry.real,
        );
    }
    // 15. Existing write denials are made read-only, whatever their kind,
    //     unless a read denial already covers them. `/` is handled by
    //     `deny_all_writes` above.
    for entry in &no_write {
        if entry.exists.is_none() || entry.real == Path::new("/") {
            continue;
        }
        if denies_read
            .iter()
            .any(|denied| contains(denied, &entry.real))
        {
            continue;
        }
        push_unique(&mut mounts, Mask::ReadOnly, &entry.real);
    }
    if deny_all_writes {
        // Nothing is writable, so even device nodes are hidden. `/dev/null`
        // and `/dev/tty` remain reachable only through the write-allowed
        // case, which never reaches this branch.
        mounts.push((Mask::HideDirectory, PathBuf::from("/dev")));
    }

    // 16. A boundary that would hide the launcher itself must refuse: bwrap
    //     execs it inside the sandbox, so hiding it would look like a
    //     missing command instead of a refusal.
    if mounts.iter().any(|(mask, target)| {
        matches!(mask, Mask::HideDirectory | Mask::HideFile) && contains(target, &request.launcher)
    }) {
        return Err(Refusal::new(Code::Unsupported, REASON_LAUNCHER_HIDDEN));
    }

    let mut args = base_args(writable_root);
    args.extend(mount_args(&mounts));
    args.push("--chdir".into());
    args.push(cwd.real.clone().into_os_string());

    let plan = Plan {
        program,
        identity,
        args,
        seccomp: seccomp_bytes(abi),
    };
    // 17. Cost bound on the result, the same figure the shared module uses
    //     for its profile. Refused, never clipped.
    if !plan.within_argv_budget() {
        return Err(Refusal::new(
            Code::ResourceExhausted,
            "Local sandbox plan is too large",
        ));
    }
    Ok(Some(plan))
}

/// Baseline `linuxArgs`: namespace hardening, then the host root read-only
/// (or bound when the whole root is writable), then bwrap's own `/dev` and
/// a read-only `/proc`.
///
/// `--disable-userns` is not optional. A host whose Bubblewrap is too old to
/// accept it reports `none`; nothing here drops a flag to make a launch work.
pub fn base_args(writable_root: bool) -> Vec<OsString> {
    [
        "--unshare-user",
        "--disable-userns",
        "--unshare-pid",
        "--unshare-ipc",
        "--cap-drop",
        "ALL",
        if writable_root { "--bind" } else { "--ro-bind" },
        "/",
        "/",
        "--dev",
        "/dev",
        "--proc",
        "/proc",
        "--remount-ro",
        "/proc",
    ]
    .iter()
    .map(OsString::from)
    .collect()
}

/// Mount arguments in the reviewed two-phase order.
///
/// Bubblewrap applies mounts in argument order and a later mount on an
/// ancestor covers everything nested under it, so the order is the policy:
///
/// * **Phase 1** — writable binds and read-only fallbacks, ascending by path
///   length, so an ancestor is mounted before anything nested in it and an
///   explicit write grant under a read-only parent survives.
/// * **Phase 2** — every hide mask, after all binds, so a read denial always
///   covers an overlapping write grant, even when the denied path is the
///   shorter one.
///
/// Sorting everything by length alone would let a short hidden path be
/// overwritten by a longer writable child, which is exactly the leak the hide
/// masks exist to prevent. Grouping by kind alone would mount the read-only
/// parent after the writable child and silently revoke the grant.
pub fn mount_args(mounts: &[(Mask, PathBuf)]) -> Vec<OsString> {
    let mut visible: Vec<&(Mask, PathBuf)> = mounts
        .iter()
        .filter(|(mask, _)| matches!(mask, Mask::Bind | Mask::ReadOnly))
        .collect();
    visible.sort_by_key(|(_, path)| path.as_os_str().len());
    let mut hidden: Vec<&(Mask, PathBuf)> = mounts
        .iter()
        .filter(|(mask, _)| matches!(mask, Mask::HideDirectory | Mask::HideFile))
        .collect();
    hidden.sort_by_key(|(_, path)| path.as_os_str().len());

    let mut args = Vec::new();
    for (mask, target) in visible {
        args.push(match mask {
            Mask::Bind => "--bind".into(),
            // The only other visible mask.
            _ => "--ro-bind".into(),
        });
        args.push(target.clone().into_os_string());
        args.push(target.clone().into_os_string());
    }
    for (mask, target) in hidden {
        match mask {
            Mask::HideDirectory => {
                for arg in ["--perms", "000", "--tmpfs"] {
                    args.push(arg.into());
                }
                args.push(target.clone().into_os_string());
                args.push("--remount-ro".into());
                args.push(target.clone().into_os_string());
            }
            // The only other hidden mask.
            _ => {
                args.push("--ro-bind".into());
                args.push("/dev/null".into());
                args.push(target.clone().into_os_string());
            }
        }
    }
    args
}

/// Add `(mask, target)` unless the exact target is already mounted. The
/// first writer for a path wins: binds come first, so a grant already placed
/// is not replaced by a later denial of the same exact path. That is safe
/// only because step 12 has already removed every grant that a denial
/// covers, so an exact-path collision can only be two denials.
fn push_unique(mounts: &mut Vec<(Mask, PathBuf)>, mask: Mask, target: &Path) {
    if !mounts.iter().any(|(_, existing)| existing == target) {
        mounts.push((mask, target.to_path_buf()));
    }
}

// ---------------------------------------------------------------------------
// Path observation
// ---------------------------------------------------------------------------

/// One policy path after resolution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Observed {
    /// Canonical path when it exists; otherwise the nearest existing
    /// ancestor plus the unresolved tail, which is what a mount argument
    /// must name.
    pub real: PathBuf,
    /// `Some(is_dir)` when the path itself exists, `None` when it does not.
    pub exists: Option<bool>,
    /// Nearest existing ancestor directory of an absent path, or the path's
    /// parent when it exists.
    pub ancestor: PathBuf,
}

fn observe(path: &Path) -> Result<Observed, Refusal> {
    if !path.is_absolute() {
        return Err(Refusal::new(
            Code::InvalidArgument,
            "A sandbox path must be absolute",
        ));
    }
    // `..` after the caller's own canonicalization would be resolved by the
    // kernel, not by this policy, so it is refused outright (DV-13).
    if path
        .components()
        .any(|component| component == Component::ParentDir)
    {
        return Err(Refusal::new(
            Code::InvalidArgument,
            "A sandbox path may not contain '..' after resolution",
        ));
    }
    let mut probe = path.to_path_buf();
    let mut tail: Vec<OsString> = Vec::new();
    for _ in 0..MAX_OBSERVE_DEPTH {
        match fs::canonicalize(&probe) {
            Ok(base) => {
                let mut real = base.clone();
                for part in tail.iter().rev() {
                    real.push(part);
                }
                if tail.is_empty() {
                    // The path itself exists. Report whether it is a
                    // directory, which is what chooses its mask: an empty
                    // tmpfs can only replace a directory, and `/dev/null`
                    // can only replace a non-directory. Reading "exists" as
                    // "is a directory" would try to mount a tmpfs over a
                    // plain file.
                    let is_dir = fs::symlink_metadata(&real).map_err(observe_error)?.is_dir();
                    return Ok(Observed {
                        real,
                        exists: Some(is_dir),
                        ancestor: probe.clone(),
                    });
                }
                return Ok(Observed {
                    real,
                    exists: None,
                    ancestor: base,
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // A dangling symlink cannot be masked by shadowing its
                // parent: the link itself would stay reachable and resolve
                // once its target appears. Refuse instead of approximating.
                if probe
                    .symlink_metadata()
                    .is_ok_and(|meta| meta.file_type().is_symlink())
                {
                    return Err(Refusal::new(
                        Code::PermissionDenied,
                        "A sandbox path changed during resolution",
                    ));
                }
                let Some(name) = probe.file_name().map(|name| name.to_os_string()) else {
                    return Err(Refusal::new(
                        Code::InvalidArgument,
                        "A sandbox path is not representable",
                    ));
                };
                tail.push(name);
                let Some(parent) = probe.parent() else {
                    return Err(Refusal::new(
                        Code::InvalidArgument,
                        "A sandbox path is not representable",
                    ));
                };
                probe = parent.to_path_buf();
            }
            Err(error) => return Err(observe_error(error)),
        }
    }
    Err(Refusal::new(
        Code::InvalidArgument,
        "A sandbox path could not be resolved",
    ))
}

/// Filesystem refusals carry the OS error kind and no path text, exactly as
/// the shared `files::file_error` does for the caller's own paths.
fn observe_error(error: std::io::Error) -> Refusal {
    let code = match error.kind() {
        std::io::ErrorKind::NotFound => Code::PathNotFound,
        std::io::ErrorKind::NotADirectory => Code::NotADirectory,
        std::io::ErrorKind::PermissionDenied => Code::PermissionDenied,
        _ => Code::Unavailable,
    };
    Refusal::new(code, "A sandbox path could not be inspected")
}

/// `*` is understood only as the whole entry. Any other pattern is refused
/// rather than approximated.
fn glob_like(item: &str) -> bool {
    item != "*" && item.chars().any(|c| matches!(c, '*' | '?' | '['))
}

fn resolve_all(root: &Path, items: &[String]) -> Result<Vec<Observed>, Refusal> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        // `*` means "the whole host" and is handled by the caller; it must
        // never become a mount of its own.
        if item == "*" {
            continue;
        }
        if item.contains('\0') || item.is_empty() {
            return Err(Refusal::new(
                Code::InvalidArgument,
                "Invalid Local work path",
            ));
        }
        let target = if Path::new(item).is_absolute() {
            PathBuf::from(item)
        } else {
            root.join(item)
        };
        let observed = observe(&target)?;
        // A policy path may not invent a mount inside the private /dev or
        // /proc trees, which bwrap mounts itself.
        if in_private_tree(&observed.real) {
            return Err(Refusal::new(
                Code::PermissionDenied,
                "The Linux sandbox cannot remount its private /dev or /proc trees",
            ));
        }
        out.push(observed);
    }
    Ok(out)
}

fn in_private_tree(real: &Path) -> bool {
    ["/dev", "/proc"]
        .iter()
        .any(|root| contains(Path::new(root), real))
}

/// Lexical containment after canonicalization: `path` is at or under `root`.
pub fn contains(root: &Path, path: &Path) -> bool {
    path == root || path.starts_with(root)
}

// ---------------------------------------------------------------------------
// Trusted Bubblewrap
// ---------------------------------------------------------------------------

/// A resolved executable plus the identity string that decides whether a
/// cached probe result may be reused: a replaced binary has a different
/// `dev`/`ino`/`ctime`/`size`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrustedExecutable {
    pub path: PathBuf,
    pub identity: String,
}

/// First fixed path that qualifies. `None` means "no sandbox", never
/// "sandbox without this check".
pub fn trusted_bwrap() -> Option<TrustedExecutable> {
    BWRAP_PATHS
        .iter()
        .find_map(|candidate| trusted_system_executable(Path::new(candidate)))
}

/// Resolve a system executable without trusting anything the request
/// controls, in the baseline's terms: absolute path, `realpath`, a regular
/// file, root-owned, not group/world-writable, executable, and **every
/// ancestor up to `/`** root-owned and not group/world-writable so the path
/// cannot be swapped under us. The identity carries the same fields as the
/// baseline, with `ctime` at nanosecond precision.
pub fn trusted_system_executable(candidate: &Path) -> Option<TrustedExecutable> {
    use std::os::unix::fs::MetadataExt;

    if !candidate.is_absolute() {
        return None;
    }
    let path = fs::canonicalize(candidate).ok()?;
    let meta = fs::metadata(&path).ok()?;
    if !meta.is_file() || meta.uid() != 0 || meta.mode() & 0o022 != 0 || meta.mode() & 0o111 == 0 {
        return None;
    }
    let mut ancestor = path.parent()?.to_path_buf();
    loop {
        let dir = fs::metadata(&ancestor).ok()?;
        if dir.uid() != 0 || dir.mode() & 0o022 != 0 {
            return None;
        }
        if ancestor == Path::new("/") {
            break;
        }
        ancestor = ancestor.parent()?.to_path_buf();
    }
    // `realpath` is length-prefixed so a `:` in a path cannot make two
    // different binaries share an identity: the identity is the key that
    // decides whether a cached probe result may be reused, so an ambiguous
    // encoding would be a way to reuse a stale verification.
    let location = path.display().to_string();
    let identity = format!(
        "{}:{}:{:x}:{:x}:{:x}.{:x}:{:x}",
        location.len(),
        location,
        meta.dev(),
        meta.ino(),
        meta.ctime(),
        meta.ctime_nsec(),
        meta.size()
    );
    Some(TrustedExecutable { path, identity })
}

// ---------------------------------------------------------------------------
// Seccomp
// ---------------------------------------------------------------------------

/// Linux UAPI audit architecture and syscall numbers, taken from the
/// baseline, not from a library's guess.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Abi {
    pub machine: &'static str,
    pub audit: u32,
    pub socket: u32,
}

pub const X64: Abi = Abi {
    machine: "x86_64",
    audit: 0xc000_003e,
    socket: 41,
};
pub const ARM64: Abi = Abi {
    machine: "aarch64",
    audit: 0xc000_00b7,
    socket: 198,
};

/// The ABI of the host this build runs on, or `None` where there is no
/// verified seccomp profile.
pub fn host_abi() -> Option<&'static Abi> {
    match std::env::consts::ARCH {
        "x86_64" => Some(&X64),
        "aarch64" => Some(&ARM64),
        _ => None,
    }
}

/// The ABI for a NAMED architecture, so a test can state what it exercises
/// without depending on the host it runs on. The shipped path reads
/// [`host_abi`].
#[cfg(test)]
pub fn abi(name: &str) -> Option<&'static Abi> {
    match name {
        "x86_64" => Some(&X64),
        "aarch64" => Some(&ARM64),
        _ => None,
    }
}

const LD_W_ABS: u16 = 0x20;
const JEQ: u16 = 0x15;
const JGE: u16 = 0x35;
const RET: u16 = 0x06;
const RET_KILL_THREAD: u32 = 0x8000_0000;
const RET_ERRNO_EACCES: u32 = 0x0005_000d;
const RET_ALLOW: u32 = 0x7fff_0000;
const IO_URING_SYSCALLS: [u32; 3] = [425, 426, 427];
const DENIED_SOCKET_DOMAINS: [u32; 2] = [1, 16]; // AF_UNIX, AF_NETLINK

/// One classic BPF instruction over `struct seccomp_data`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Insn {
    pub code: u16,
    pub jt: u8,
    pub jf: u8,
    pub k: u32,
}

/// The baseline filter, instruction by instruction:
///
/// * only the native 64-bit audit arch may reach `ALLOW`; anything else is
///   killed with `RET_KILL_THREAD`;
/// * on x64 the whole x32 alias range (`nr >= 512`) is killed;
/// * `io_uring_setup` / `enter` / `register` get `EACCES`;
/// * `socket()` is allowed for every domain except `AF_UNIX` and `AF_NETLINK`.
pub fn seccomp_rules(abi: &Abi) -> Vec<Insn> {
    let mut r = vec![
        Insn {
            code: LD_W_ABS,
            jt: 0,
            jf: 0,
            k: 4,
        }, // load arch
        Insn {
            code: JEQ,
            jt: 1,
            jf: 0,
            k: abi.audit,
        },
        Insn {
            code: RET,
            jt: 0,
            jf: 0,
            k: RET_KILL_THREAD,
        },
        Insn {
            code: LD_W_ABS,
            jt: 0,
            jf: 0,
            k: 0,
        }, // load nr
    ];
    if abi.machine == "x86_64" {
        r.push(Insn {
            code: JGE,
            jt: 0,
            jf: 1,
            k: 512,
        }); // x32 alias range
        r.push(Insn {
            code: RET,
            jt: 0,
            jf: 0,
            k: RET_KILL_THREAD,
        });
    }
    for syscall in IO_URING_SYSCALLS {
        r.push(Insn {
            code: JEQ,
            jt: 0,
            jf: 1,
            k: syscall,
        });
        r.push(Insn {
            code: RET,
            jt: 0,
            jf: 0,
            k: RET_ERRNO_EACCES,
        });
    }
    // On a match, skip the blanket ALLOW and fall through to the domain
    // check; on anything else, allow immediately.
    r.push(Insn {
        code: JEQ,
        jt: 1,
        jf: 0,
        k: abi.socket,
    });
    r.push(Insn {
        code: RET,
        jt: 0,
        jf: 0,
        k: RET_ALLOW,
    });
    r.push(Insn {
        code: LD_W_ABS,
        jt: 0,
        jf: 0,
        k: 16,
    }); // args[0] low word
    for domain in DENIED_SOCKET_DOMAINS {
        r.push(Insn {
            code: JEQ,
            jt: 0,
            jf: 1,
            k: domain,
        });
        r.push(Insn {
            code: RET,
            jt: 0,
            jf: 0,
            k: RET_ERRNO_EACCES,
        });
    }
    r.push(Insn {
        code: RET,
        jt: 0,
        jf: 0,
        k: RET_ALLOW,
    });
    r
}

/// The `struct sock_filter` array as little-endian bytes: the blob bwrap
/// reads back from the sealed descriptor.
pub fn seccomp_bytes(abi: &Abi) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(seccomp_rules(abi).len() * 8);
    for insn in seccomp_rules(abi) {
        bytes.extend_from_slice(&insn.code.to_le_bytes());
        bytes.push(insn.jt);
        bytes.push(insn.jf);
        bytes.extend_from_slice(&insn.k.to_le_bytes());
    }
    bytes
}

// ---------------------------------------------------------------------------
// Capability evidence
// ---------------------------------------------------------------------------

/// What this host can actually do, established by running Bubblewrap, never
/// by reading a version string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Evidence {
    /// A real restricted launch succeeded with the delivery hardening.
    Verified,
    /// The mechanism cannot work here for a permanent reason: the binary is
    /// missing, untrusted, too old, or has no profile for this ABI.
    Unsupported(&'static str),
    /// The mechanism exists but this host's policy refuses to let it run.
    /// Nothing in this module changes host policy to make it pass.
    Blocked(&'static str),
}

impl Evidence {
    /// The `(sandbox, sandbox_reason)` pair this evidence means. The shipped
    /// receipt is built by `shell.rs` from the measured `Sandbox`, so this is
    /// the evidence's own statement, read by the tests that pin it.
    #[cfg(test)]
    pub fn fact(self) -> (&'static str, &'static str) {
        match self {
            Self::Verified => ("bubblewrap", ""),
            Self::Unsupported(reason) | Self::Blocked(reason) => ("none", reason),
        }
    }
}

/// Pure: turn one Bubblewrap run into evidence. The two distinctions that
/// matter are separated on purpose: "this binary cannot do it" is permanent,
/// "this host will not allow it" is policy, and neither may be reported as
/// the other. The observed Ubuntu 24.04 text
/// `bwrap: setting up uid map: Permission denied` is a `Blocked` fact, not
/// an old-binary fact.
pub fn classify(success: bool, stderr: &[u8]) -> Evidence {
    if success {
        return Evidence::Verified;
    }
    let text = String::from_utf8_lossy(stderr);
    let lowered = text.to_ascii_lowercase();
    // Matched case-insensitively: the reviewed rule is about the diagnostic,
    // not its capitalisation, and bwrap's own wording has changed case
    // between versions.
    if lowered.contains("unrecognized option") || lowered.contains("unknown option") {
        Evidence::Unsupported(REASON_OPTION)
    } else if lowered.contains("uid map")
        || lowered.contains("uid_map")
        || lowered.contains("permission denied")
        || lowered.contains("operation not permitted")
    {
        Evidence::Blocked(REASON_HOST_POLICY)
    } else {
        Evidence::Blocked(REASON_OTHER)
    }
}

/// Pure: does a `bwrap --help` text name every option the plan needs? A
/// substring match is deliberate — `--bind` must not be satisfied by
/// `--ro-bind`, so the match is on the option as a whole word: either the
/// line starts with it or it is preceded by a non-option character, and it
/// is followed by a separator or end of line.
#[cfg(test)]
pub fn required_flags_present(help: &str) -> bool {
    REQUIRED_FLAGS.iter().all(|flag| names_option(help, flag))
}

#[cfg(test)]
fn names_option(help: &str, option: &str) -> bool {
    help.lines().any(|line| {
        let mut rest = line;
        while let Some(at) = rest.find(option) {
            // The character before the option must not extend it into a
            // longer option name (`--ro-bind` is not `--bind`).
            let extends = rest[..at]
                .chars()
                .next_back()
                .is_some_and(|c| c == '-' || c.is_ascii_alphanumeric());
            let before_ok = !extends;
            let after = &rest[at + option.len()..];
            let after_ok = after.is_empty() || after.starts_with([' ', '\t', ',', '[', ']']);
            if before_ok && after_ok {
                return true;
            }
            rest = &rest[at + 1..];
        }
        false
    })
}

/// Pure: the one question `--help` cannot answer is left to a real launch;
/// this is the exact argv that launch uses, so what is probed is what is
/// delivered. A probe with fewer flags than a real plan would verify less
/// than it claims.
#[cfg(test)]
pub fn probe_args() -> Vec<OsString> {
    let mut args = base_args(false);
    args.push("--".into());
    args.push("/bin/true".into());
    args
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(args: &[OsString]) -> Vec<String> {
        args.iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect()
    }

    fn p(value: &str) -> PathBuf {
        PathBuf::from(value)
    }

    /// A throw-away tree shaped like the baseline's own probe fixture.
    struct Fixture {
        root: PathBuf,
    }

    impl Fixture {
        fn new(tag: &str) -> Self {
            // Canonicalize the base first: `/tmp` is a symlink on macOS and
            // the plan always reports canonical paths.
            let base = fs::canonicalize(std::env::temp_dir()).expect("temp dir");
            let root = base.join(format!(
                "bwrap-plan-{tag}-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0)
            ));
            fs::create_dir_all(root.join("work/cwd")).expect("cwd");
            fs::create_dir_all(root.join("work/credentials")).expect("credentials");
            fs::create_dir_all(root.join("work/no-read")).expect("no-read");
            fs::create_dir_all(root.join("work/no-write")).expect("no-write");
            fs::write(root.join("work/credentials/key"), "fixture").expect("key");
            fs::write(root.join("work/no-read/file"), "fixture").expect("file");
            fs::write(root.join("work/no-write/file"), "fixture").expect("file");
            fs::write(root.join("outside"), "fixture").expect("outside");
            Self { root }
        }

        fn at(&self, name: &str) -> PathBuf {
            self.root.join(name)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn paths(writable: &str, write_denied: &[&str], read_denied: &[&str]) -> Paths {
        Paths {
            writable: vec![writable.to_owned()],
            write_denied: write_denied.iter().map(|s| s.to_string()).collect(),
            read_denied: read_denied.iter().map(|s| s.to_string()).collect(),
        }
    }

    fn request(root: &Path, cwd: &Path, apply: Apply, paths: Paths) -> Request {
        Request {
            root: root.to_path_buf(),
            cwd: cwd.to_path_buf(),
            apply,
            paths,
            host: HostRoots::default(),
            launcher: p("/usr/lib/anywhere-device"),
        }
    }

    // ---- the typed request, before any mechanism is consulted ----

    #[test]
    fn no_boundary_is_none_and_consults_nothing() {
        let request = request(&p("/"), &p("/"), Apply::Never, Paths::default());
        assert_eq!(plan(&request), Ok(None));
    }

    #[test]
    fn a_boundary_beside_apply_never_is_refused_not_dropped() {
        for paths in [
            Paths {
                writable: vec![".".into()],
                ..Paths::default()
            },
            Paths {
                write_denied: vec!["x".into()],
                ..Paths::default()
            },
            Paths {
                read_denied: vec!["x".into()],
                ..Paths::default()
            },
        ] {
            let request = request(&p("/nonexistent-root"), &p("/"), Apply::Never, paths);
            let refusal = plan(&request).unwrap_err();
            assert_eq!(refusal.code, Code::InvalidArgument);
            assert!(refusal.rejected());
        }
        // A host root without the sandbox is refused the same way, before
        // any filesystem work.
        let mut request = request(
            &p("/nonexistent-root"),
            &p("/"),
            Apply::Never,
            Paths::default(),
        );
        request.host.denied.push(p("/home/user/.ssh"));
        assert_eq!(plan(&request).unwrap_err().code, Code::InvalidArgument);
    }

    #[test]
    fn host_roots_require_the_restricted_policy() {
        let mut request = request(&p("/"), &p("/"), Apply::Escaped, Paths::default());
        request.host.denied.push(p("/home/user/.ssh"));
        assert_eq!(
            plan(&request).unwrap_err().detail,
            "Host sandbox denials require the restricted sandbox policy"
        );
    }

    #[test]
    fn too_many_paths_is_refused_before_any_resolution() {
        let many: Vec<String> = (0..129).map(|i| i.to_string()).collect();
        let request = Request {
            paths: Paths {
                writable: many,
                ..Paths::default()
            },
            ..request(
                &p("/nonexistent-root"),
                &p("/"),
                Apply::Restricted,
                Paths::default(),
            )
        };
        assert_eq!(plan(&request).unwrap_err().code, Code::ResourceExhausted);
    }

    #[test]
    fn too_many_host_roots_is_refused_like_too_many_paths() {
        let request = Request {
            host: HostRoots {
                denied: (0..129).map(|_| p("/home/user/.ssh")).collect(),
            },
            ..request(
                &p("/nonexistent-root"),
                &p("/"),
                Apply::Restricted,
                paths("work", &[], &[]),
            )
        };
        assert_eq!(plan(&request).unwrap_err().code, Code::ResourceExhausted);
    }

    // ---- fail-closed: the mechanism is verified, never assumed ----

    #[test]
    fn trust_rejects_relative_and_missing_candidates() {
        assert!(trusted_system_executable(&p("bwrap")).is_none());
        assert!(trusted_system_executable(&p("/nonexistent/bwrap")).is_none());
    }

    /// A file the test account owns can never pass the root-ownership test:
    /// the predicate refuses a user-owned fixture rather than trusting it.
    #[test]
    fn trust_rejects_a_user_owned_fixture() {
        let f = Fixture::new("trust");
        let file = f.at("bwrap");
        fs::write(&file, b"#!/bin/sh\n").expect("fixture file");
        assert!(trusted_system_executable(&file).is_none());
    }

    /// `/bin/sh` is a root-owned system binary on both POSIX hosts this
    /// crate builds for, so it exercises the accepting side of the predicate.
    /// If this ever failed, every restricted request would be refused.
    #[test]
    fn a_root_owned_system_binary_is_trusted() {
        let trusted = trusted_system_executable(&p("/bin/sh")).expect("/bin/sh is a system binary");
        assert!(trusted.path.is_absolute());
        // `len:realpath:dev:ino:ctime.sec:ctime.nsec:size`, every number in
        // hex so a decimal `.` can never appear inside a field.
        let mut fields = trusted.identity.split(':');
        let len: usize = fields.next().unwrap().parse().unwrap();
        let location = fields.next().unwrap();
        assert_eq!(len, location.len());
        assert_eq!(Path::new(location), trusted.path);
        let rest: Vec<&str> = fields.collect();
        assert_eq!(rest.len(), 4);
        assert_eq!(rest[2].split('.').count(), 2);
        assert!(
            rest.iter()
                .all(|f| f.chars().all(|c| c.is_ascii_hexdigit() || c == '.'))
        );
    }

    #[test]
    fn the_lookup_only_ever_considers_three_fixed_absolute_paths() {
        assert_eq!(BWRAP_PATHS.len(), 3);
        assert_eq!(
            BWRAP_PATHS,
            ["/usr/bin/bwrap", "/bin/bwrap", "/usr/local/bin/bwrap"]
        );
        assert!(
            BWRAP_PATHS
                .iter()
                .all(|candidate| Path::new(candidate).is_absolute())
        );
        // Root write is refused by a constant, so no call site can pass it.
        // A `const` assertion pins the value at compile time instead of
        // trusting a runtime check that can never fail.
        const _: () = assert!(FORBID_HOST_ROOT_WRITE);
    }

    /// The probe launches exactly the hardening a delivery carries. A probe
    /// with fewer flags would verify less than it claims.
    #[test]
    fn the_probe_never_drops_namespace_hardening() {
        let probe = text(&probe_args());
        for required in [
            "--unshare-user",
            "--disable-userns",
            "--unshare-pid",
            "--unshare-ipc",
        ] {
            assert!(probe.contains(&required.to_string()), "{required} missing");
        }
        assert!(probe.windows(2).any(|w| w == ["--cap-drop", "ALL"]));
        assert!(probe.windows(3).any(|w| w == ["--ro-bind", "/", "/"]));
        assert!(probe.windows(2).any(|w| w == ["--remount-ro", "/proc"]));
        assert!(!probe.contains(&"--bind".to_string()));
        assert_eq!(probe.last().unwrap(), "/bin/true");
        assert_eq!(probe[probe.len() - 2], "--");
    }

    // ---- capability evidence ----

    /// The observed Ubuntu 24.04 refusal is host policy, not an old binary.
    #[test]
    fn a_uid_map_eperm_is_host_policy_not_a_build_limitation() {
        assert_eq!(
            classify(false, b"bwrap: setting up uid map: Permission denied"),
            Evidence::Blocked(REASON_HOST_POLICY)
        );
    }

    #[test]
    fn an_unknown_option_is_permanent_not_policy() {
        assert_eq!(
            classify(false, b"bwrap: unrecognized option '--disable-userns'"),
            Evidence::Unsupported(REASON_OPTION)
        );
        assert_eq!(
            classify(false, b"bwrap: Unknown option --perms"),
            Evidence::Unsupported(REASON_OPTION)
        );
    }

    #[test]
    fn a_successful_launch_is_verified_and_reports_bubblewrap() {
        assert_eq!(classify(true, b""), Evidence::Verified);
        assert_eq!(classify(true, b"noise on stderr"), Evidence::Verified);
        assert_eq!(Evidence::Verified.fact(), ("bubblewrap", ""));
    }

    #[test]
    fn an_unexplained_failure_is_blocked_and_never_verified() {
        assert_eq!(classify(false, b""), Evidence::Blocked(REASON_OTHER));
        assert_eq!(
            classify(
                false,
                b"bwrap: Can't mount proc on /proc: Permission denied"
            ),
            Evidence::Blocked(REASON_HOST_POLICY)
        );
        for evidence in [
            Evidence::Unsupported(REASON_NO_TRUSTED),
            Evidence::Unsupported(REASON_OPTION),
            Evidence::Unsupported(REASON_ABI),
            Evidence::Blocked(REASON_HOST_POLICY),
            Evidence::Blocked(REASON_OTHER),
        ] {
            let (sandbox, reason) = evidence.fact();
            assert_eq!(
                sandbox, "none",
                "only a verified launch may report a sandbox"
            );
            assert!(!reason.is_empty(), "none must carry a reason");
        }
    }

    /// `--bind` must not be satisfied by `--ro-bind`, and an option must be
    /// spelled as a whole word rather than be a prefix of another.
    #[test]
    fn required_flags_are_matched_as_whole_options() {
        let all = REQUIRED_FLAGS.join("\n");
        assert!(required_flags_present(&all));
        let ro_only = all.replace("--bind", "--ro-bind");
        assert!(
            !required_flags_present(&ro_only),
            "--ro-bind must not stand in for --bind"
        );
        let help = format!(
            "Usage:\n  bwrap [OPTIONS] COMMAND\n\nOptions:\n{}\n  -h, --help",
            REQUIRED_FLAGS
                .iter()
                .map(|f| format!("  {f} <ARG>"))
                .collect::<Vec<_>>()
                .join("\n")
        );
        assert!(required_flags_present(&help));
        assert!(!required_flags_present(""));
        assert!(!required_flags_present(
            &all.replace("--perms", "--permission")
        ));
    }

    // ---- seccomp: the baseline program, byte for byte ----

    /// The baseline's instruction sequence, typed out independently so a
    /// change in `seccomp_rules` has to argue with this table.
    fn expected_x64() -> Vec<(u16, u8, u8, u32)> {
        vec![
            (LD_W_ABS, 0, 0, 4),
            (JEQ, 1, 0, 0xc000_003e),
            (RET, 0, 0, RET_KILL_THREAD),
            (LD_W_ABS, 0, 0, 0),
            (JGE, 0, 1, 512),
            (RET, 0, 0, RET_KILL_THREAD),
            (JEQ, 0, 1, 425),
            (RET, 0, 0, RET_ERRNO_EACCES),
            (JEQ, 0, 1, 426),
            (RET, 0, 0, RET_ERRNO_EACCES),
            (JEQ, 0, 1, 427),
            (RET, 0, 0, RET_ERRNO_EACCES),
            (JEQ, 1, 0, 41),
            (RET, 0, 0, RET_ALLOW),
            (LD_W_ABS, 0, 0, 16),
            (JEQ, 0, 1, 1),
            (RET, 0, 0, RET_ERRNO_EACCES),
            (JEQ, 0, 1, 16),
            (RET, 0, 0, RET_ERRNO_EACCES),
            (RET, 0, 0, RET_ALLOW),
        ]
    }

    #[test]
    fn x64_filter_matches_the_baseline_instruction_table() {
        let actual: Vec<_> = seccomp_rules(&X64)
            .into_iter()
            .map(|insn| (insn.code, insn.jt, insn.jf, insn.k))
            .collect();
        assert_eq!(actual, expected_x64());
    }

    #[test]
    fn arm64_uses_its_own_audit_arch_and_has_no_x32_range() {
        let rules = seccomp_rules(&ARM64);
        assert!(
            rules
                .iter()
                .any(|insn| insn.code == JEQ && insn.k == 0xc000_00b7)
        );
        assert!(rules.iter().any(|insn| insn.code == JEQ && insn.k == 198));
        assert!(
            !rules.iter().any(|insn| insn.code == JGE),
            "the x32 alias range only exists on x64"
        );
    }

    #[test]
    fn filter_bytes_are_eight_little_endian_bytes_per_instruction() {
        let bytes = seccomp_bytes(&X64);
        assert_eq!(bytes.len(), expected_x64().len() * 8);
        assert_eq!(
            &bytes[..8],
            &[0x20, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00]
        );
        // The first RET KILL_THREAD: code 0x0006, k 0x80000000 little-endian.
        assert_eq!(
            &bytes[16..24],
            &[0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80]
        );
        assert_eq!(seccomp_bytes(&ARM64).len(), (expected_x64().len() - 2) * 8);
    }

    #[test]
    fn an_architecture_without_a_profile_is_refused() {
        assert!(abi("riscv64").is_none());
        assert!(abi("x86_64") == Some(&X64));
        assert!(abi("aarch64") == Some(&ARM64));
    }

    // ---- mount ordering: two phases, and the order is the policy ----

    #[test]
    fn mounts_are_binds_by_length_then_hide_masks() {
        let mounts = vec![
            (Mask::HideFile, p("/w/no-read")),
            (Mask::ReadOnly, p("/w/no-write")),
            (Mask::Bind, p("/w/deep/cwd")),
            (Mask::Bind, p("/w/a")),
            (Mask::HideDirectory, p("/w/credentials")),
        ];
        assert_eq!(
            text(&mount_args(&mounts)),
            [
                "--bind",
                "/w/a",
                "/w/a",
                "--ro-bind",
                "/w/no-write",
                "/w/no-write",
                // A longer bind still precedes the masks.
                "--bind",
                "/w/deep/cwd",
                "/w/deep/cwd",
                // Hide masks last, whatever their length.
                "--ro-bind",
                "/dev/null",
                "/w/no-read",
                "--perms",
                "000",
                "--tmpfs",
                "/w/credentials",
                "--remount-ro",
                "/w/credentials",
            ]
        );
    }

    /// A read denial outranks an overlapping write grant even when the denied
    /// path is the shorter one. One global length sort would emit the bind
    /// after the mask and hand the contents back to the command.
    #[test]
    fn a_short_hide_mask_still_overrides_a_longer_writable_child() {
        let mounts = vec![
            (Mask::Bind, p("/w/credentials/inner")),
            (Mask::HideDirectory, p("/w/cred")),
        ];
        let args = text(&mount_args(&mounts));
        let bind = args
            .iter()
            .position(|a| a == "/w/credentials/inner")
            .expect("bind");
        let hidden = args.iter().position(|a| a == "/w/cred").expect("mask");
        assert!(
            bind < hidden,
            "the hide mask must be applied after every bind: {args:?}"
        );
    }

    /// The regression the phase-1 sort exists for: a later mount on an
    /// ancestor covers everything nested under it, so mounting the read-only
    /// parent after the writable child would silently revoke the grant.
    #[test]
    fn an_ancestor_is_mounted_before_a_child() {
        let mounts = vec![(Mask::Bind, p("/w/deep")), (Mask::ReadOnly, p("/w"))];
        let args = text(&mount_args(&mounts));
        let ancestor = args.iter().position(|a| a == "/w").expect("/w");
        let child = args.iter().position(|a| a == "/w/deep").expect("/w/deep");
        assert!(
            ancestor < child,
            "the read-only ancestor must be applied first: {args:?}"
        );
    }

    #[test]
    fn base_args_match_the_baseline_order_for_both_roots() {
        assert_eq!(
            text(&base_args(false)),
            [
                "--unshare-user",
                "--disable-userns",
                "--unshare-pid",
                "--unshare-ipc",
                "--cap-drop",
                "ALL",
                "--ro-bind",
                "/",
                "/",
                "--dev",
                "/dev",
                "--proc",
                "/proc",
                "--remount-ro",
                "/proc",
            ]
        );
        let writable = text(&base_args(true));
        // Index 6 is the root mount; everything around it is identical.
        assert_eq!(&writable[6..9], ["--bind", "/", "/"]);
        assert_eq!(&writable[..6], &text(&base_args(false))[..6]);
        assert_eq!(&writable[9..], &text(&base_args(false))[9..]);
    }

    // ---- the plan end to end, on a host that has a trusted Bubblewrap ----

    // ---- the plan end to end, on every host ----

    /// A synthetic but fully shaped mechanism: the plan's path logic does
    /// not care which binary it names, only that one was trusted and which
    /// ABI it is for. The real entry point [`plan`] never accepts one from a
    /// caller; this exists so the mount rules below run on a host that has
    /// no Bubblewrap (and so cannot hide behind a `cfg` that skips them).
    fn synthetic() -> (Option<TrustedExecutable>, Option<&'static Abi>) {
        (
            Some(TrustedExecutable {
                path: p("/usr/bin/bwrap"),
                identity: "14:/usr/bin/bwrap:1:2:3.4:5".into(),
            }),
            Some(&X64),
        )
    }

    fn planned(f: &Fixture, apply: Apply, paths: Paths) -> Result<Plan, Refusal> {
        plan_with(
            &request(&f.root, &f.at("work/cwd"), apply, paths),
            synthetic(),
        )
        .map(Option::unwrap)
    }

    /// The mount portion of the argv: between bwrap's own `/proc` remount
    /// (the 15th argument of `base_args`) and `--chdir`.
    fn mounts_of(plan: &Plan) -> Vec<String> {
        let args = text(&plan.args);
        let at = args
            .iter()
            .position(|a| a == "--chdir")
            .expect("--chdir terminates the mounts");
        args[15..at].to_vec()
    }

    fn shown(path: &Path) -> String {
        path.display().to_string()
    }

    #[test]
    fn without_a_trusted_bwrap_a_restricted_request_is_refused() {
        let f = Fixture::new("no-bwrap");
        let request = request(
            &f.root,
            &f.at("work/cwd"),
            Apply::Restricted,
            paths("work", &[], &[]),
        );
        let refusal = plan_with(&request, (None, Some(&X64))).unwrap_err();
        assert_eq!(refusal.code, Code::Unsupported);
        assert_eq!(refusal.detail, REASON_NO_TRUSTED);
        assert!(refusal.rejected());
        // An ABI without a verified profile is its own refusal, and a trusted
        // binary alone does not make up for it.
        let refusal = plan_with(&request, (synthetic().0, None)).unwrap_err();
        assert_eq!(refusal.code, Code::Unsupported);
        assert_eq!(refusal.detail, REASON_ABI);
    }

    /// A malformed request is refused for its own reason, never reported as
    /// "no Bubblewrap": the request's shape is checked before the mechanism.
    #[test]
    fn a_malformed_request_is_refused_before_the_mechanism_is_consulted() {
        let f = Fixture::new("shape-first");
        let request = request(
            &f.root,
            &f.at("work/cwd"),
            Apply::Restricted,
            paths("work", &[], &[]),
        );
        assert_eq!(
            plan_with(&request, (None, None)).unwrap_err().detail,
            REASON_NO_TRUSTED
        );
        let mut escaped = request.clone();
        escaped.apply = Apply::Escaped;
        escaped.host.denied.push(f.at("work/credentials"));
        assert_eq!(
            plan_with(&escaped, (None, None)).unwrap_err().detail,
            "Host sandbox denials require the restricted sandbox policy"
        );
    }

    #[test]
    fn a_read_only_host_root_plus_one_writable_directory() {
        let f = Fixture::new("basic");
        let plan = planned(&f, Apply::Restricted, paths("work", &[], &[])).expect("plan");
        let work = shown(&f.at("work"));
        assert_eq!(mounts_of(&plan), ["--bind", &work, &work]);
        // The host root is read-only and the cwd is the one canonical answer.
        assert!(text(&plan.args)[..15].contains(&"--ro-bind".to_string()));
        assert_eq!(
            plan.args.last().unwrap(),
            &f.at("work/cwd").into_os_string()
        );
        assert_eq!(plan.program, p("/usr/bin/bwrap"));
        assert_eq!(plan.seccomp, seccomp_bytes(&X64));
        assert!(plan.within_argv_budget());
    }

    #[test]
    fn a_missing_denied_path_shadows_its_parent_and_creates_nothing() {
        let f = Fixture::new("missing");
        let missing = f.at("work/no-write/not-yet");
        let plan = planned(
            &f,
            Apply::Restricted,
            paths("work", &["work/no-write/not-yet"], &[]),
        )
        .expect("plan");
        assert!(
            !missing.exists(),
            "the host must not gain a placeholder for a denied path"
        );
        let parent = shown(&f.at("work/no-write"));
        let mounts = mounts_of(&plan);
        let at = mounts
            .iter()
            .position(|m| m == &parent)
            .expect("parent is shadowed");
        assert_eq!(mounts[at - 1], "--ro-bind");
    }

    #[test]
    fn a_read_denied_directory_is_hidden_and_a_file_is_replaced_by_dev_null() {
        let f = Fixture::new("hide");
        let dir =
            planned(&f, Apply::Restricted, paths("work", &[], &["work/no-read"])).expect("plan");
        let hidden = shown(&f.at("work/no-read"));
        assert!(mounts_of(&dir).windows(6).any(|w| w
            == [
                "--perms",
                "000",
                "--tmpfs",
                &hidden,
                "--remount-ro",
                &hidden
            ]));

        let file = planned(
            &f,
            Apply::Restricted,
            paths("work", &[], &["work/no-read/file"]),
        )
        .expect("plan");
        let target = shown(&f.at("work/no-read/file"));
        assert!(
            mounts_of(&file)
                .windows(3)
                .any(|w| w == ["--ro-bind", "/dev/null", target.as_str()])
        );
    }

    /// Host roots are read denials the caller cannot talk away. They are
    /// absolute and already resolved, so they are not read relative to the
    /// request root, and the host file is untouched: the plan creates and
    /// removes nothing.
    #[test]
    fn host_roots_are_hidden_even_when_the_caller_denies_nothing() {
        let f = Fixture::new("host-roots");
        let mut request = request(
            &f.root,
            &f.at("work/cwd"),
            Apply::Restricted,
            paths("work", &[], &[]),
        );
        request.host.denied.push(f.at("work/credentials"));
        let plan = plan_with(&request, synthetic())
            .map(Option::unwrap)
            .expect("plan");
        let hidden = shown(&f.at("work/credentials"));
        assert!(mounts_of(&plan).windows(6).any(|w| w
            == [
                "--perms",
                "000",
                "--tmpfs",
                &hidden,
                "--remount-ro",
                &hidden
            ]));
        assert_eq!(
            fs::read_to_string(f.at("work/credentials/key")).unwrap(),
            "fixture"
        );
    }

    /// The regression the phase-1 sort exists for, produced end to end: an
    /// absent denied path turns its parent read-only, while an explicitly
    /// allowed directory nested under that parent stays writable and is
    /// mounted after it.
    #[test]
    fn an_explicit_grant_survives_a_read_only_parent_from_an_absent_denial() {
        let f = Fixture::new("grant-under-absent");
        fs::create_dir_all(f.at("work/deep/granted")).expect("granted");
        let policy = Paths {
            writable: vec!["work".into(), "work/deep/granted".into()],
            write_denied: vec!["work/deep/not-yet".into()],
            read_denied: vec![],
        };
        let plan = planned(&f, Apply::Restricted, policy).expect("plan");
        assert!(
            !f.at("work/deep/not-yet").exists(),
            "no placeholder may be created"
        );
        let mounts = mounts_of(&plan);
        let parent = shown(&f.at("work/deep"));
        let child = shown(&f.at("work/deep/granted"));
        let parent_at = mounts.iter().position(|m| m == &parent).expect("parent");
        let child_at = mounts.iter().position(|m| m == &child).expect("child");
        assert_eq!(mounts[parent_at - 1], "--ro-bind");
        assert_eq!(mounts[child_at - 1], "--bind");
        assert!(
            parent_at < child_at,
            "the read-only parent must be mounted first or it revokes the grant: {mounts:?}"
        );
    }

    /// Denials beat grants: a writable entry under a denied root is not
    /// mounted writable at all, and the denied root is read-only.
    #[test]
    fn a_writable_path_inside_a_denied_root_is_not_mounted_writable() {
        let f = Fixture::new("nested");
        let plan = planned(
            &f,
            Apply::Restricted,
            paths("work/no-write", &["work"], &[]),
        )
        .expect("plan");
        let mounts = mounts_of(&plan);
        assert!(!mounts.iter().any(|m| m == "--bind"), "{mounts:?}");
        assert_eq!(
            mounts,
            ["--ro-bind", &shown(&f.at("work")), &shown(&f.at("work"))]
        );
    }

    /// A read denial that covers the working directory refuses the whole
    /// request: there is no cwd the command could enter.
    #[test]
    fn a_read_denied_working_directory_refuses_the_whole_request() {
        let f = Fixture::new("deny-cwd");
        let refusal = planned(&f, Apply::Restricted, paths("work", &[], &["work"])).unwrap_err();
        assert_eq!(refusal.code, Code::PermissionDenied);
        let star = Paths {
            writable: vec!["work".into()],
            read_denied: vec!["*".into()],
            ..Paths::default()
        };
        assert_eq!(
            planned(&f, Apply::Restricted, star).unwrap_err().code,
            Code::PermissionDenied
        );
    }

    #[test]
    fn a_dangling_symlink_denied_path_is_refused_not_approximated() {
        use std::os::unix::fs::symlink;
        let f = Fixture::new("dangling");
        symlink(f.at("work/missing-target"), f.at("work/no-read/dangling")).expect("symlink");
        let refusal = planned(
            &f,
            Apply::Restricted,
            paths("work", &[], &["work/no-read/dangling"]),
        )
        .unwrap_err();
        assert_eq!(refusal.code, Code::PermissionDenied);
    }

    #[test]
    fn only_the_bare_star_is_a_pattern() {
        let f = Fixture::new("glob");
        for pattern in ["work/*", "work/?.x", "work/[a]"] {
            let refusal = planned(
                &f,
                Apply::Restricted,
                Paths {
                    writable: vec![pattern.into()],
                    ..Paths::default()
                },
            )
            .unwrap_err();
            assert_eq!(refusal.code, Code::InvalidArgument, "{pattern}");
        }
    }

    #[test]
    fn a_policy_path_inside_the_private_dev_or_proc_trees_is_refused() {
        let f = Fixture::new("private-trees");
        for private in ["/dev/shm", "/proc/self"] {
            let refusal = planned(
                &f,
                Apply::Restricted,
                Paths {
                    read_denied: vec![private.into()],
                    writable: vec!["work".into()],
                    ..Paths::default()
                },
            )
            .unwrap_err();
            assert_eq!(refusal.code, Code::PermissionDenied, "{private}");
        }
    }

    #[test]
    fn a_restricted_request_without_a_write_boundary_is_refused() {
        let f = Fixture::new("no-boundary");
        let refusal = planned(&f, Apply::Restricted, Paths::default()).unwrap_err();
        assert_eq!(refusal.code, Code::PermissionDenied);
        assert_eq!(refusal.detail, "Explicit write boundaries are required");
    }

    /// Host root write is refused by the backend whatever spelling reaches
    /// it: `*`, a writable `/`, or an escape. None yields a plan.
    #[test]
    fn host_root_write_is_refused_by_the_backend_in_every_spelling() {
        let f = Fixture::new("root-write");
        let detail = "This Device Runtime cannot grant host root write access";
        let star = planned(
            &f,
            Apply::Escaped,
            Paths {
                writable: vec!["*".into()],
                ..Paths::default()
            },
        )
        .unwrap_err();
        assert_eq!((star.code, star.detail), (Code::PermissionDenied, detail));
        let slash = planned(&f, Apply::Escaped, paths("/", &[], &[])).unwrap_err();
        assert_eq!((slash.code, slash.detail), (Code::PermissionDenied, detail));
        // `write_denied: ["*"]` denies all writes and never reaches the grant.
        let all = planned(
            &f,
            Apply::Restricted,
            Paths {
                writable: vec!["*".into()],
                write_denied: vec!["*".into()],
                ..Paths::default()
            },
        )
        .unwrap_err();
        assert_eq!((all.code, all.detail), (Code::PermissionDenied, detail));
    }

    /// A boundary that would hide the launcher itself refuses: bwrap execs it
    /// inside the sandbox, so hiding it would look like a missing command.
    #[test]
    fn a_boundary_that_hides_the_launcher_is_refused() {
        let f = Fixture::new("launcher-hidden");
        let mut request = request(
            &f.root,
            &f.at("work/cwd"),
            Apply::Restricted,
            paths("work", &[], &["/usr/lib"]),
        );
        request.launcher = p("/usr/lib/anywhere-device");
        let refusal = plan_with(&request, synthetic()).unwrap_err();
        assert_eq!(refusal.code, Code::Unsupported);
        assert_eq!(refusal.detail, REASON_LAUNCHER_HIDDEN);
        // A read denial that does not cover the launcher is an ordinary plan.
        request.paths.read_denied = vec!["work/credentials".into()];
        assert!(plan_with(&request, synthetic()).unwrap().is_some());
    }

    /// An escape request is never a plan on this backend. The baseline
    /// treats `outside_sandbox` itself as a request for host-root write and
    /// refuses it under `forbidHostRootWrite`; the reviewed slice keeps that
    /// veto as a constant here. This pins the behaviour the baseline has
    /// (`sandboxLaunch({policy: escaped, forbidHostRootWrite: true})` is
    /// `PERMISSION_DENIED`), so a change to it must argue with this test.
    ///
    /// It is not a gap in DV-12: an approved escape arrives as
    /// `apply_sandbox: false, outside_sandbox: false`, which is
    /// [`Apply::Never`] and never reaches this policy.
    #[test]
    fn an_escape_is_refused_by_the_backend_and_never_becomes_a_plan() {
        let f = Fixture::new("escape");
        let refusal = planned(&f, Apply::Escaped, paths("work", &[], &[])).unwrap_err();
        assert_eq!(refusal.code, Code::PermissionDenied);
        assert_eq!(
            refusal.detail,
            "This Device Runtime cannot grant host root write access"
        );
        assert!(refusal.rejected());
    }

    /// A plan past the argv budget is refused, never clipped. Every entry is
    /// an existing directory with a legal name; only the total is over the
    /// budget, and the count stays inside `MAX_PATHS`.
    #[test]
    fn a_plan_past_the_argv_budget_is_refused_not_clipped() {
        let f = Fixture::new("budget");
        // 100 existing directories whose canonical path is ~900 bytes, each
        // spelled twice per `--bind`: well past 96 KiB in total.
        let segment = "s".repeat(200);
        let mut writable = Vec::new();
        for i in 0..100 {
            let mut path = f.at("work");
            for _ in 0..4 {
                path = path.join(&segment);
            }
            path.push(i.to_string());
            fs::create_dir_all(&path).expect("budget directory");
            writable.push(
                path.strip_prefix(&f.root)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        assert!(writable.len() <= MAX_PATHS);
        let request = request(
            &f.root,
            &f.at("work/cwd"),
            Apply::Restricted,
            Paths {
                writable,
                ..Paths::default()
            },
        );
        let refusal = plan_with(&request, synthetic()).unwrap_err();
        assert_eq!(refusal.code, Code::ResourceExhausted);
        assert_eq!(refusal.detail, "Local sandbox plan is too large");
    }

    /// Pinned baseline behaviour, kept deliberately: a writable entry that
    /// does not exist yet is not mounted and is **not** created. The command
    /// runs under the read-only root with no grant for it.
    ///
    /// This is the baseline's own rule (`allow.filter(entry => entry.stat)`),
    /// reproduced so the seam that wires the launch knows the fact: the
    /// request's boundary is not widened to cover a path that is absent at
    /// launch time, and the caller is not told. See the batch checkpoint for
    /// the product question this raises.
    #[test]
    fn an_absent_writable_entry_is_not_mounted_and_not_created() {
        let f = Fixture::new("absent-writable");
        let absent = f.at("work/not-yet");
        let plan = planned(
            &f,
            Apply::Restricted,
            Paths {
                writable: vec!["work/not-yet".into()],
                ..Paths::default()
            },
        )
        .expect("the baseline still yields a plan");
        assert!(!absent.exists(), "the host must not gain the writable path");
        assert!(
            mounts_of(&plan).is_empty(),
            "an absent grant mounts nothing: {:?}",
            mounts_of(&plan)
        );
        // The rest of the host stays read-only, so nothing is writable at all.
        assert!(text(&plan.args)[..15].contains(&"--ro-bind".to_string()));
    }

    // ---- mask choice follows the entry's kind, not its existence ----

    /// A read-denied plain file is replaced by `/dev/null`; only a directory
    /// can become an empty tmpfs. Reading "exists" as "is a directory" would
    /// try to mount a tmpfs over a file, which bwrap refuses at launch.
    #[test]
    fn a_read_denied_plain_file_is_replaced_by_dev_null_never_a_tmpfs() {
        let f = Fixture::new("mask-by-kind");
        let file = planned(
            &f,
            Apply::Restricted,
            paths("work", &[], &["work/no-read/file"]),
        )
        .expect("plan");
        let target = shown(&f.at("work/no-read/file"));
        let mounts = mounts_of(&file);
        assert!(
            mounts
                .windows(3)
                .any(|w| w == ["--ro-bind", "/dev/null", target.as_str()]),
            "{mounts:?}"
        );
        assert!(
            !mounts.iter().any(|m| m == "--tmpfs"),
            "a file must not become a tmpfs: {mounts:?}"
        );

        let dir =
            planned(&f, Apply::Restricted, paths("work", &[], &["work/no-read"])).expect("plan");
        let hidden = shown(&f.at("work/no-read"));
        assert!(mounts_of(&dir).windows(6).any(|w| w
            == [
                "--perms",
                "000",
                "--tmpfs",
                &hidden,
                "--remount-ro",
                &hidden
            ]));
    }

    /// An existing write denial becomes a read-only bind whatever its kind:
    /// a plain file is bound read-only too, never hidden (reads stay
    /// available for a write denial) and never shadowed at its parent.
    #[test]
    fn an_existing_write_denied_plain_file_is_bound_read_only() {
        let f = Fixture::new("write-denied-file");
        let plan = planned(
            &f,
            Apply::Restricted,
            paths("work", &["work/no-write/file"], &[]),
        )
        .expect("plan");
        let target = shown(&f.at("work/no-write/file"));
        let mounts = mounts_of(&plan);
        assert!(
            mounts
                .windows(3)
                .any(|w| w == ["--ro-bind", &target, &target]),
            "{mounts:?}"
        );
        assert!(!mounts.iter().any(|m| m == "--tmpfs"), "{mounts:?}");
        // The parent is not shadowed: the denied path itself exists.
        let parent = shown(&f.at("work/no-write"));
        assert!(!mounts.iter().any(|m| m == &parent), "{mounts:?}");
    }
}
