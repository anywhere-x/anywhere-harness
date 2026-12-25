use serde::Deserialize;

use super::files;

#[cfg(target_os = "windows")]
#[path = "sandbox_windows.rs"]
pub(crate) mod windows;

// The mechanism half of this module: the Seatbelt profile, the account probe
// and the constants naming them. They read `/usr/bin/sandbox-exec` and the
// account database through `rustix`, which this crate builds only on macOS
// and Linux, so they stay behind that gate. The `Policy` above the gate is
// pure data and compiles on every host.
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
};

#[cfg(any(target_os = "macos", target_os = "linux"))]
use super::Fault;

#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(super) const SEATBELT: &str = "/usr/bin/sandbox-exec";
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(super) const SHELL: &str = "/bin/sh";
#[cfg(any(target_os = "macos", target_os = "linux"))]
const MAX_PATHS: usize = 128;
#[cfg(any(target_os = "macos", target_os = "linux"))]
const MAX_PROFILE_BYTES: usize = 64 * 1024;

#[cfg(target_os = "macos")]
const DEFAULT_SHELL_PATH: &str = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
#[cfg(target_os = "linux")]
const DEFAULT_SHELL_PATH: &str = "/usr/local/bin:/usr/bin:/bin:/usr/local/sbin:/usr/sbin:/sbin";

/// The v11 `exec` `policy` member, as the contract declares it: pure data,
/// compiled on every host so the one reading of "this request asks for the
/// sandbox" is stated once. The host that applies it is the host's own fact
/// (`profile` here, or `linux_plan`), and those stay in their own `cfg`s.
///
/// The fields are read only where the policy is APPLIED — `profile` on macOS
/// and Linux, `requested` and `linux_plan` on Linux — and a host that applies
/// no sandbox (Windows) has this type for the one reading that takes a
/// request's params ([`Policy::asks_for_sandbox`]) alone. There the fields
/// are retained-but-unread: `serde` still populates them, so a policy is
/// validated against the contract's shape on every host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(any(target_os = "macos", target_os = "linux", target_os = "windows")), allow(dead_code))]
pub(crate) struct Policy {
    apply_sandbox: bool,
    outside_sandbox: bool,
    #[serde(default, deserialize_with = "files::present")]
    sandbox_paths: Option<SandboxPaths>,
}

impl Policy {
    /// Whether the request asks for the sandbox MECHANISM: an explicit
    /// `apply_sandbox`. This is NOT the same question [`Self::asks_for_sandbox`]
    /// answers, and the two must not be folded into one.
    ///
    /// The launch reads a policy that is already parsed, and an escape
    /// (`apply_sandbox: true, outside_sandbox: true`) is still a request the
    /// mechanism must answer for itself: on Linux the plan refuses it with
    /// `PERMISSION_DENIED` (host root write is never granted), and a host with
    /// no verified mechanism refuses it with `DEVICE_UNSUPPORTED`. Reading it
    /// as "not a sandbox request" would skip both and let the launch fall
    /// through to a different refusal, so the answer stays `apply_sandbox`
    /// alone — the reading the two Linux consumers (`Shell::launch_command`,
    /// `terminal::Record::open`) were written against.
    ///
    /// Whether the Device can apply it remains the Device's own verdict (DV-09).
    #[cfg(target_os = "linux")]
    pub(super) fn requested(&self) -> bool {
        self.apply_sandbox
    }

    /// Whether a REQUEST asks for the sandbox, read from its params alone.
    ///
    /// This is the structural shape only — `policy.apply_sandbox` is the
    /// boolean `true` and `policy.outside_sandbox` is the boolean `false` —
    /// never a parse of the whole policy. That separation is deliberate: a
    /// policy that is present but malformed (a non-boolean, an unknown key)
    /// still counts as "asking for the sandbox" here, so the command-path and
    /// sandbox admission still read its `sandbox_paths` and refuse a bad one
    /// rather than silently treating the request as unsandboxed. Whether a
    /// well-shaped policy is APPLICABLE is the launch's own verdict.
    pub(crate) fn asks_for_sandbox(params: &serde_json::Map<String, serde_json::Value>) -> bool {
        let Some(policy) = params.get("policy") else {
            return false;
        };
        policy.get("apply_sandbox").and_then(serde_json::Value::as_bool) == Some(true)
            && policy.get("outside_sandbox").and_then(serde_json::Value::as_bool) == Some(false)
    }
}

#[cfg(target_os = "linux")]
impl Policy {
    pub(super) fn linux_plan(
        self,
        root: &str,
        cwd: &Path,
        launcher: PathBuf,
        denials: &[PathBuf],
    ) -> Result<super::launch::sandbox_linux::Plan, Fault> {
        use super::launch::sandbox_linux::{self, Apply, HostRoots, Paths, Request};

        let apply = match (self.apply_sandbox, self.outside_sandbox) {
            (true, false) => Apply::Restricted,
            (true, true) => Apply::Escaped,
            (false, _) => return Err(files::invalid("Sandbox policy requires apply_sandbox")),
        };
        let paths = self.sandbox_paths.unwrap_or_default();
        let request = Request {
            root: PathBuf::from(root),
            cwd: cwd.to_owned(),
            apply,
            paths: Paths {
                writable: paths.writable,
                write_denied: paths.write_denied,
                read_denied: paths.read_denied,
            },
            host: HostRoots { denied: denials.to_vec() },
            launcher,
        };
        sandbox_linux::plan(&request)
            .map_err(|error| Fault::rejected(error.code.wire(), error.detail))?
            .ok_or_else(|| files::invalid("Sandbox policy requires apply_sandbox"))
    }
}

/// The `sandbox_paths` member. Parsed on every host so a policy is refused
/// for a malformed member wherever it arrives; read only where the paths are
/// applied (`profile`, `linux_plan`), which no sandbox-less host does.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(any(target_os = "macos", target_os = "linux", target_os = "windows")), allow(dead_code))]
struct SandboxPaths {
    #[serde(default)]
    writable: Vec<String>,
    #[serde(default)]
    write_denied: Vec<String>,
    #[serde(default)]
    read_denied: Vec<String>,
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[derive(Clone)]
pub(super) struct Account {
    home: PathBuf,
    name: String,
    login_shell: String,
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
impl Account {
    pub(super) fn from_lookup(output: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(output).ok()?;
        let mut name = None;
        let mut home = None;
        let mut login_shell = None;
        for line in text.lines() {
            if let Some(value) = line.strip_prefix("dir: ")
                && home.replace(PathBuf::from(value)).is_some()
            {
                return None;
            }
            if let Some(value) = line.strip_prefix("name: ")
                && name.replace(value.to_owned()).is_some()
            {
                return None;
            }
            if let Some(value) = line.strip_prefix("shell: ")
                && login_shell.replace(value).is_some()
            {
                return None;
            }
        }
        let home = home.filter(|path| path.is_absolute() && path.parent().is_some())?;
        let home = fs::canonicalize(home).ok()?;
        let name = name.filter(|name| !name.is_empty() && !name.contains('\0'))?;
        let login_shell = login_shell
            .filter(|value| !value.is_empty())
            .unwrap_or(SHELL);
        Some(Self {
            home,
            name,
            login_shell: login_shell.to_owned(),
        })
    }

    pub(super) fn into_home(self) -> PathBuf {
        self.home
    }

    pub(super) fn login_shell(&self) -> Result<&str, Fault> {
        // These system shells support the login flags and disabling job control
        // used by the launcher to keep ordinary descendants in the owned group.
        match self.login_shell.as_str() {
            path @ ("/bin/zsh" | "/bin/bash" | SHELL)
                if rustix::fs::access(path, rustix::fs::Access::EXEC_OK).is_ok() =>
            {
                Ok(path)
            }
            _ => Err(files::unsupported(
                "The account login shell is unavailable for managed Local terminals",
            )),
        }
    }

    pub(super) fn environment(&self, cwd: &Path, shell: &str) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("HOME".into(), self.home.to_string_lossy().into_owned()),
            ("USER".into(), self.name.clone()),
            ("LOGNAME".into(), self.name.clone()),
            ("PATH".into(), DEFAULT_SHELL_PATH.into()),
            ("SHELL".into(), shell.into()),
            ("PWD".into(), cwd.to_string_lossy().into_owned()),
            ("TERM".into(), "xterm-256color".into()),
        ])
    }
}

/// The Seatbelt profile for one launch.
///
/// `denials` are the trees the host itself protects. They are not part of the
/// request policy: they travel beside the params, are refused unless the
/// request really asks for the restricted sandbox, and are appended after the
/// caller's own rules so that neither can relax the other. They are not
/// counted against the caller's `MAX_PATHS`; the profile byte ceiling is the
/// one bound they share with it.
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(super) fn profile(
    root: &str,
    policy: Policy,
    slave: Option<&Path>,
    denials: &[PathBuf],
) -> Result<Option<String>, Fault> {
    if !policy.apply_sandbox {
        // A host denial is a restriction; without the sandbox it could not be
        // applied, and silently dropping it would publish the tree as
        // unprotected. Refuse before anything is spawned, naming no path.
        if policy.outside_sandbox || policy.sandbox_paths.is_some() || !denials.is_empty() {
            return Err(files::invalid("Sandbox policy requires apply_sandbox"));
        }
        return Ok(None);
    }
    let paths = policy.sandbox_paths.unwrap_or_default();
    // An escape request is not the restricted sandbox, so a host denial has
    // nothing to attach to. Refusing it keeps the two bindings honest: the
    // caller that really means the restricted sandbox passes the trees, and
    // one that means the escape passes none. Dropping them silently would
    // publish the protected trees as unprotected.
    if policy.outside_sandbox && !denials.is_empty() {
        return Err(files::invalid(
            "Host sandbox denials require the restricted sandbox policy",
        ));
    }
    if paths
        .writable
        .len()
        .saturating_add(paths.write_denied.len())
        .saturating_add(paths.read_denied.len())
        > MAX_PATHS
    {
        return Err(Fault::rejected(
            "RESOURCE_EXHAUSTED",
            "Too many Local sandbox paths",
        ));
    }
    let mut rules = String::from("(version 1)\n(allow default)\n");
    if !policy.outside_sandbox {
        rules.push_str("(deny file-write*)\n(allow file-write* (literal \"/dev/null\") (literal \"/dev/tty\"))\n");
        if let Some(path) = slave {
            push_path(&mut rules, "allow file-write*", "literal", path)?;
        }
        for path in paths.writable {
            if path == "*" {
                return Err(Fault::rejected(
                    "PERMISSION_DENIED",
                    "A restricted command cannot grant the host root for writing",
                ));
            }
            let absolute = files::target(root, &path)?;
            let canonical = fs::canonicalize(&absolute).map_err(files::file_error)?;
            if canonical.parent().is_none() {
                return Err(Fault::rejected(
                    "PERMISSION_DENIED",
                    "A restricted command cannot grant the host root for writing",
                ));
            }
            if !canonical.is_dir() {
                return Err(Fault::rejected(
                    "NOT_A_DIRECTORY",
                    "A writable sandbox root must be a directory",
                ));
            }
            push_path(&mut rules, "allow file-write*", "subpath", &canonical)?;
        }
    }
    for path in paths.write_denied {
        deny(&mut rules, "deny file-write*", &files::target(root, &path)?)?;
    }
    for path in paths.read_denied {
        deny(
            &mut rules,
            "deny file-read* file-write*",
            &files::target(root, &path)?,
        )?;
    }
    // The host's trees are absolute and already declared by the host, so they
    // are not read relative to the request root. They deny reading as well as
    // writing, they come last, and they are bounded by the profile's own byte
    // ceiling rather than by the caller's path count.
    for path in denials {
        deny(&mut rules, "deny file-read* file-write*", path)?;
    }
    Ok(Some(rules))
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn deny(rules: &mut String, operation: &str, path: &Path) -> Result<(), Fault> {
    let resolved = crate::resolve_target(path).map_err(files::file_error)?;
    if resolved
        .components()
        .any(|component| component == Component::ParentDir)
    {
        return Err(files::invalid(
            "A denied sandbox path could not be resolved",
        ));
    }
    push_path(rules, operation, "subpath", &resolved)
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn push_path(rules: &mut String, operation: &str, filter: &str, path: &Path) -> Result<(), Fault> {
    let value = path
        .to_str()
        .filter(|value| !value.chars().any(char::is_control))
        .ok_or_else(|| files::invalid("A sandbox path is not representable"))?;
    let quoted = serde_json::to_string(value)
        .map_err(|_| files::invalid("A sandbox path is not representable"))?;
    rules.push_str(&format!("({operation} ({filter} {quoted}))\n"));
    if rules.len() > MAX_PROFILE_BYTES {
        return Err(Fault::rejected(
            "RESOURCE_EXHAUSTED",
            "Local sandbox profile is too large",
        ));
    }
    Ok(())
}

/// The two questions this module answers must stay apart. `requested()` is
/// the Linux launch's "does this ask for the sandbox MECHANISM", and an
/// escape is still such a request: the plan refuses it with
/// `PERMISSION_DENIED` (host root write is never granted), which is what
/// `tests/local_ipc/commands_linux.rs` expects from a Bubblewrap host.
/// `asks_for_sandbox()` is the bindings' "does this ask for the RESTRICTED
/// sandbox", and an escape is not. Folding the first into the second once
/// made an escape skip the plan and answer `DEVICE_UNSUPPORTED` instead.
///
/// Linux only, like `requested()` itself: it is the one host that reads a
/// parsed policy, so it is the one host where the two can be confused.
#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::Policy;

    fn policy(apply: bool, outside: bool) -> Policy {
        serde_json::from_value(serde_json::json!({
            "apply_sandbox": apply, "outside_sandbox": outside
        }))
        .expect("a fully stated policy parses")
    }

    /// @proves DV-09 DV-12
    #[test]
    fn an_escape_still_asks_for_the_mechanism_but_not_for_the_restricted_sandbox() {
        let escape = policy(true, true);
        assert!(escape.requested(), "an escape reaches the plan, which refuses it");
        let restricted = policy(true, false);
        assert!(restricted.requested());
        assert!(!policy(false, false).requested(), "no sandbox asked for");
        // The bindings' reading is the other one, and the two differ exactly on the escape.
        let asks = |apply: bool, outside: bool| {
            let mut params = serde_json::Map::new();
            params.insert(
                "policy".into(),
                serde_json::json!({"apply_sandbox": apply, "outside_sandbox": outside}),
            );
            Policy::asks_for_sandbox(&params)
        };
        assert!(asks(true, false));
        assert!(!asks(true, true), "an escape is not the restricted sandbox");
        assert!(!asks(false, false));
    }
}
