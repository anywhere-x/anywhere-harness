//! Command-launch path admission for the SSH dual-transport listener.
//!
//! The ordinary SSH product reserves its package and Runtime storage trees.
//! This module checks the launch's working directory, log path and sandbox
//! writable roots. The launcher enforces read and write restrictions through
//! the requested sandbox. Unsandboxed code runs with its account's permissions.
//!
//! The protected trees are *declared by the host* in the Run profile
//! (`deny_roots`). Nothing here guesses them from the executable's own
//! location or from the account's home: a listener whose profile declares
//! none keeps exactly the behaviour it had, and file primitives are not
//! touched at all (DV-34 — they run under the system account's permissions).

use std::{
    ffi::OsString,
    fs, io,
    path::{Component, Path, PathBuf},
};

use serde_json::Value;

use crate::local_ipc::Fault;

/// The operations that start a command. Anything else is admitted at once.
pub(super) const LAUNCH_OPERATIONS: &[&str] = &["exec", "terminal.open"];

/// How many links one walk follows before it stops, the same bound the
/// Device's own path resolution uses.
const MAX_LINKS: usize = 40;

/// The host-declared trees a command may not run in, write its process logs
/// into, or receive as a writable sandbox root.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct ProtectedRoots {
    roots: Vec<PathBuf>,
    reserve_runtime_storage: bool,
}

impl ProtectedRoots {
    pub(super) fn new(roots: impl IntoIterator<Item = PathBuf>) -> Self {
        let mut protected = Self::default();
        protected.extend(roots);
        protected
    }

    fn extend(&mut self, roots: impl IntoIterator<Item = PathBuf>) {
        for root in roots {
            if root.is_absolute() && !self.roots.contains(&root) {
                self.roots.push(root);
            }
        }
    }

    /// Fixed roots remain in scope alongside the ones currently registered.
    pub(super) fn with_storage(mut self, registered: Vec<PathBuf>) -> Self {
        self.reserve_runtime_storage = true;
        self.extend(registered);
        self
    }

    pub(super) fn as_slice(&self) -> &[PathBuf] {
        &self.roots
    }

    pub(super) fn is_empty(&self) -> bool {
        self.roots.is_empty() && !self.reserve_runtime_storage
    }

    /// Whether `candidate` lies inside a protected tree.
    fn contains(&self, candidate: &Path) -> bool {
        (self.reserve_runtime_storage && Self::runtime_storage_component(candidate))
            || self.roots.iter().any(|root| contains(root, candidate))
    }

    /// Whether `candidate` is inside the runtime storage the SSH storage
    /// registry reserves. Only a host that builds that registry can reserve
    /// one; elsewhere `reserve_runtime_storage` is never set, so the answer
    /// is the one an unset flag already gives.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    fn runtime_storage_component(candidate: &Path) -> bool {
        super::ssh_storage_registry::has_runtime_storage_component(candidate)
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    fn runtime_storage_component(candidate: &Path) -> bool {
        let _ = candidate;
        false
    }

    /// Whether `candidate` *covers* a protected tree: the tree lies inside
    /// it. A writable root that covers a tree would hand the command the
    /// tree's contents, so this is refused as well as the plain case.
    fn covers(&self, candidate: &Path) -> bool {
        self.roots.iter().any(|root| contains(candidate, root))
    }

    /// The admission decision for one launch, made before anything is spawned.
    ///
    /// * `cwd` and the process-log directory are always checked: the command
    ///   runs in one and the Device writes into the other.
    /// * Writable sandbox roots are checked only while the sandbox is really
    ///   enforced — the request asked for it and the Device is about to apply
    ///   it. A request that runs unsandboxed carries no writable-root policy
    ///   to admit, so there is nothing of its kind to check.
    ///
    /// With no protected tree the paths are only resolved, with the same
    /// answers the listener gave before any tree could be declared.
    pub(super) fn authorize(
        &self,
        operation: &str,
        params: &serde_json::Map<String, Value>,
        sandbox_enforced: bool,
    ) -> Result<(), Fault> {
        if !LAUNCH_OPERATIONS.contains(&operation) {
            return Ok(());
        }
        let invalid = || Fault::rejected("INVALID_ARGUMENT", "Invalid Device command path");
        let unresolved = || Fault::rejected("PERMISSION_DENIED", "Device command path could not be resolved");
        let denied = || Fault::rejected("PERMISSION_DENIED", "Path is outside device scope");
        let root = params.get("root").and_then(Value::as_str).ok_or_else(invalid)?;
        let cwd = params.get("cwd").and_then(Value::as_str).ok_or_else(invalid)?;
        let root = Path::new(root);
        let mut used = vec![PathBuf::from(cwd)];
        if logs_are_written(params) {
            used.push(root.join("process-logs"));
        }
        // Every path is resolved as the launcher resolves it, whatever the
        // host protects: the shape of the request is refused the same way on
        // every listener. `cwd` must be absolute, exactly as before.
        for path in &used {
            if !path.is_absolute() || path.as_os_str().as_encoded_bytes().contains(&0) {
                return Err(invalid());
            }
        }
        // A writable root exists only for a request that asks for the sandbox
        // and stays inside it; its shape is checked on every host. The reading
        // of "asks for the sandbox" is the launch authority's own.
        let writable = if crate::local_ipc::sandbox::Policy::asks_for_sandbox(params) {
            writable(params)?.iter().map(|path| root.join(path)).collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        if self.is_empty() {
            // Nothing is protected: the paths are only resolved, with the
            // same answers the listener gave before any tree could be
            // declared.
            for path in used.iter().chain(&writable) {
                resolve(path).map_err(|_| unresolved())?;
            }
            return Ok(());
        }
        for path in &used {
            self.admit_within(path)?;
        }
        // The writable roots are held to the protected trees only where the
        // sandbox will really be applied; elsewhere the Shell refuses the
        // request before anything is spawned, so nothing of theirs reaches a
        // process.
        if sandbox_enforced {
            for path in &writable {
                // A writable root must neither lie in a protected tree nor
                // cover one: the second would grant the command the tree.
                self.admit_within(path)?;
                if self.covers(&resolve(path).map_err(|_| denied())?) {
                    return Err(denied());
                }
            }
        } else {
            for path in &writable {
                resolve(path).map_err(|_| unresolved())?;
            }
        }
        Ok(())
    }

    /// One path the command *uses*: refused when the walk to it crosses a
    /// protected tree, or when its real target lies in one.
    fn admit_within(&self, path: &Path) -> Result<(), Fault> {
        let denied = || Fault::rejected("PERMISSION_DENIED", "Path is outside device scope");
        if !path.is_absolute() || path.as_os_str().as_encoded_bytes().contains(&0) {
            return Err(Fault::rejected("INVALID_ARGUMENT", "Invalid Device command path"));
        }
        if self.crosses(path)? {
            return Err(denied());
        }
        if self.contains(&resolve(path).map_err(|_| denied())?) {
            return Err(denied());
        }
        Ok(())
    }

    /// Whether the walk from the filesystem root to `target` passes through a
    /// protected tree, links followed as the kernel follows them.
    ///
    /// A name inside a protected directory may be a link pointing elsewhere.
    /// Resolving only the final target would admit it, although the command
    /// reaches that target *through* the protected tree. So every component
    /// is examined in turn: a component whose path so far is protected is
    /// denied, and a link met on the way has its destination spliced in and
    /// is walked the same way. An entry that does not exist yet is not a link
    /// and the walk simply continues through it, as the Device's own
    /// resolution keeps a missing tail.
    fn crosses(&self, target: &Path) -> Result<bool, Fault> {
        let denied = || Fault::rejected("PERMISSION_DENIED", "Path is outside device scope");
        // The walk starts at the filesystem root, so every `read_link` is
        // absolute exactly as the kernel would see it.
        let mut directory = PathBuf::from("/");
        let mut pending: Vec<OsString> = target
            .components()
            .filter_map(|part| match part {
                Component::RootDir | Component::Prefix(_) | Component::CurDir => None,
                other => Some(other.as_os_str().to_owned()),
            })
            .collect();
        let mut links = 0;
        while !pending.is_empty() {
            let name = pending.remove(0);
            if name == ".." {
                directory.pop();
                continue;
            }
            directory.push(&name);
            if self.contains(&directory) {
                return Ok(true);
            }
            let destination = match fs::read_link(&directory) {
                Ok(destination) => destination,
                // Not a link — an ordinary entry, or one not created yet.
                Err(error) if error.kind() == io::ErrorKind::InvalidInput => continue,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                // An unreadable or unusable component cannot be verified.
                Err(_) => return Err(denied()),
            };
            links += 1;
            if links > MAX_LINKS {
                return Err(denied());
            }
            if destination.is_absolute() {
                directory.clear();
                directory.push("/");
            } else {
                directory.pop();
            }
            pending.splice(
                0..0,
                destination
                    .components()
                    .filter_map(|part| match part {
                        Component::RootDir | Component::Prefix(_) | Component::CurDir => None,
                        other => Some(other.as_os_str().to_owned()),
                    }),
            );
        }
        Ok(false)
    }
}

/// Whether the Device writes process logs for this launch: a background
/// process always, a foreground command only when it may turn into one.
fn logs_are_written(params: &serde_json::Map<String, Value>) -> bool {
    params.get("background_on_budget").and_then(Value::as_bool) == Some(true)
}

/// The writable sandbox roots the request states, each an absolute path or
/// one relative to `root`.
fn writable(params: &serde_json::Map<String, Value>) -> Result<Vec<String>, Fault> {
    let invalid = || Fault::rejected("INVALID_ARGUMENT", "Invalid Device command path");
    let Some(list) = params
        .get("policy")
        .and_then(|policy| policy.get("sandbox_paths"))
        .and_then(|paths| paths.get("writable"))
        .and_then(Value::as_array)
    else {
        return Ok(Vec::new());
    };
    list.iter()
        .map(|path| path.as_str().map(str::to_owned).ok_or_else(invalid))
        .collect()
}

/// Resolve the real target: existing ancestors resolved, a missing tail kept
/// as written — the Device's own path resolution.
fn resolve(path: &Path) -> io::Result<PathBuf> {
    crate::resolve_target(path)
}

/// Directory containment, not a string prefix: `/a/bc` is not inside `/a/b`.
pub(super) fn contains(root: &Path, candidate: &Path) -> bool {
    match (root.components().count(), candidate.components().count()) {
        (root_depth, depth) if depth < root_depth => false,
        _ => candidate.components().take(root.components().count()).eq(root.components()),
    }
}

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;

    /// One throwaway tree per case. Every path is the real path, as a host
    /// would declare it and as the Device resolves a command's.
    struct Tree {
        _temp: tempfile::TempDir,
        root: PathBuf,
    }

    impl Tree {
        fn new() -> Self {
            let temp = tempfile::Builder::new().prefix("device-command-paths-").tempdir().unwrap();
            let root = fs::canonicalize(temp.path()).unwrap();
            for name in ["store", "work", "elsewhere"] {
                fs::create_dir(root.join(name)).unwrap();
            }
            Self { _temp: temp, root }
        }

        fn path(&self, name: &str) -> PathBuf {
            self.root.join(name)
        }

        fn params(&self, operation: &str) -> serde_json::Map<String, Value> {
            let mut params = json!({"root": self.path("work"), "cwd": self.path("work"),
                "command": "exit 0", "policy": {"apply_sandbox": false, "outside_sandbox": false}})
                .as_object().unwrap().clone();
            if operation == "exec" {
                params.insert("timeout_ms".into(), json!(1000));
                params.insert("max_output_bytes".into(), json!(1024));
                params.insert("background_on_budget".into(), json!(false));
            }
            if operation == "terminal.open" {
                params.insert("cols".into(), json!(80));
                params.insert("rows".into(), json!(24));
            }
            params
        }
    }

    /// What a caller can rely on: `Ok`, or the error code of a refusal. Every
    /// refusal here is a `Fault::rejected`, which is known not to have
    /// executed anything, so the code alone tells the cases apart.
    fn verdict(result: Result<(), Fault>) -> Result<(), &'static str> {
        result.map_err(|fault| fault.code_and_detail().0)
    }

    const DENIED: Result<(), &'static str> = Err("PERMISSION_DENIED");
    const ALLOWED: Result<(), &'static str> = Ok(());

    /// Every launch operation is refused a `cwd` inside a protected tree, and
    /// the refusal is a rejection known not to have executed anything.
    // @proves DV-28 DV-12
    #[test]
    fn a_command_may_not_run_inside_a_protected_tree() {
        let tree = Tree::new();
        let protected = ProtectedRoots::new([tree.path("store")]);
        for operation in LAUNCH_OPERATIONS {
            let mut params = tree.params(operation);
            params.insert("cwd".into(), json!(tree.path("store")));
            assert_eq!(verdict(protected.authorize(operation, &params, false)), DENIED, "{operation}");
            // Deeper inside the tree is inside the tree.
            params.insert("cwd".into(), json!(tree.path("store").join("deep/er")));
            assert_eq!(verdict(protected.authorize(operation, &params, false)), DENIED, "{operation}, deeper");
        }
    }

    /// The process-log directory is written by the Device for a background
    /// launch, so it is held to the same rule as `cwd` — and only then.
    // @proves DV-28
    #[test]
    fn process_logs_are_admitted_whenever_the_device_writes_them() {
        let tree = Tree::new();
        let protected = ProtectedRoots::new([tree.path("store")]);
        // `root` inside the tree: the log directory `<root>/process-logs` would be too.
        let logs = |operation: &str, background: bool| {
            let mut params = tree.params(operation);
            params.insert("root".into(), json!(tree.path("store")));
            params.insert("cwd".into(), json!(tree.path("work")));
            params.insert("background_on_budget".into(), json!(background));
            params
        };
        assert_eq!(verdict(protected.authorize("exec", &logs("exec", true), false)), DENIED);
        // A foreground exec that cannot turn background writes no log, so a
        // protected `root` is not refused on its account.
        assert_eq!(verdict(protected.authorize("exec", &logs("exec", false), false)), ALLOWED);
        // A terminal writes no log either.
        assert_eq!(verdict(protected.authorize("terminal.open", &logs("terminal.open", false), false)), ALLOWED);
    }

    /// A name that merely shares a prefix is a different directory.
    // @proves DV-28
    #[test]
    fn containment_is_by_directory_not_by_spelling() {
        let tree = Tree::new();
        fs::create_dir(tree.path("sibling")).unwrap();
        fs::create_dir(tree.path("sibling-more")).unwrap();
        let protected = ProtectedRoots::new([tree.path("sibling")]);
        let mut params = tree.params("exec");
        params.insert("cwd".into(), json!(tree.path("sibling-more")));
        assert_eq!(verdict(protected.authorize("exec", &params, false)), ALLOWED);
        assert_eq!(verdict(protected.authorize("exec", &tree.params("exec"), false)), ALLOWED);
    }

    /// A link inside the protected tree that points back out is still a path
    /// *through* the tree: the walk denies it. A link outside the tree that
    /// leads into it is denied by where it lands.
    // @proves DV-28
    #[test]
    fn symbolic_links_cannot_lead_into_or_out_of_a_protected_tree() {
        let tree = Tree::new();
        let protected = ProtectedRoots::new([tree.path("store")]);
        // Out of the tree: `store/escape` -> `work`.
        std::os::unix::fs::symlink(tree.path("work"), tree.path("store").join("escape")).unwrap();
        let mut params = tree.params("exec");
        params.insert("cwd".into(), json!(tree.path("store").join("escape")));
        assert_eq!(verdict(protected.authorize("exec", &params, false)), DENIED, "a link out of the tree is reached through the tree");
        // Into the tree: `work/alias` -> `store`.
        std::os::unix::fs::symlink(tree.path("store"), tree.path("work").join("alias")).unwrap();
        params.insert("cwd".into(), json!(tree.path("work").join("alias")));
        assert_eq!(verdict(protected.authorize("exec", &params, false)), DENIED, "a link into the tree lands in it");
        // An ordinary directory inside `work` is still fine.
        assert_eq!(verdict(protected.authorize("exec", &tree.params("exec"), false)), ALLOWED);
    }

    /// The log directory does not exist until the first background launch
    /// creates it. A missing tail is admitted exactly as the Device's own
    /// resolution admits it — the walk does not read "not there yet" as a
    /// link, nor as an error — whether or not a tree is protected.
    // @proves DV-28
    #[test]
    fn a_process_log_directory_that_does_not_exist_yet_is_admitted() {
        let tree = Tree::new();
        assert!(!tree.path("work").join("process-logs").exists(), "the fixture starts without it");
        let mut params = tree.params("exec");
        params.insert("background_on_budget".into(), json!(true));
        assert_eq!(verdict(ProtectedRoots::default().authorize("exec", &params, false)), ALLOWED, "no protected tree");
        assert_eq!(verdict(ProtectedRoots::new([tree.path("store")]).authorize("exec", &params, false)), ALLOWED, "a protected tree elsewhere");
    }

    /// A link loop is never read as "nothing protected on the way": the walk
    /// stops past its bound and the launch is refused.
    // @proves DV-28
    #[test]
    fn a_link_loop_is_refused_rather_than_admitted() {
        let tree = Tree::new();
        let protected = ProtectedRoots::new([tree.path("store")]);
        std::os::unix::fs::symlink("loop-b", tree.path("work").join("loop-a")).unwrap();
        std::os::unix::fs::symlink("loop-a", tree.path("work").join("loop-b")).unwrap();
        let mut params = tree.params("exec");
        params.insert("cwd".into(), json!(tree.path("work").join("loop-a")));
        assert_eq!(verdict(protected.authorize("exec", &params, false)), DENIED, "with a protected tree");
        // Without a protected tree the same path is still refused — by
        // resolution, as it always was.
        assert_eq!(verdict(ProtectedRoots::default().authorize("exec", &params, false)), DENIED, "no protected tree");
    }

    /// Writable sandbox roots are admitted only while the sandbox is really
    /// enforced. An unsandboxed launch carries no writable policy, so a
    /// protected root is not refused on that account — the Shell would not
    /// apply it anyway.
    // @proves DV-12 DV-28
    #[test]
    fn writable_sandbox_roots_are_admitted_only_while_the_sandbox_is_enforced() {
        let tree = Tree::new();
        // The protected tree sits *under* the work root, so a writable root of
        // the whole work root covers it.
        fs::create_dir(tree.path("work").join("store")).unwrap();
        let protected = ProtectedRoots::new([tree.path("work").join("store")]);
        let sandboxed = |policy: serde_json::Value| {
            let mut params = tree.params("exec");
            params.insert("policy".into(), policy);
            params
        };
        let inside = |writable: &str| json!({"apply_sandbox": true, "outside_sandbox": false,
            "sandbox_paths": {"writable": [writable]}});
        // A writable root that covers the protected tree, enforced: refused.
        let covering = sandboxed(inside("."));
        assert_eq!(verdict(protected.authorize("exec", &covering, true)), DENIED, "a writable root covering a protected tree is refused under the sandbox");
        // Not enforced: nothing of its kind is admitted, so this is allowed.
        assert_eq!(verdict(protected.authorize("exec", &covering, false)), ALLOWED, "no sandbox, no writable policy to admit");
        // A sandbox request that escapes the sandbox has no writable roots either.
        let escaping = sandboxed(json!({"apply_sandbox": true, "outside_sandbox": true}));
        assert_eq!(verdict(protected.authorize("exec", &escaping, true)), ALLOWED);
        // A writable root clear of the tree is fine under the sandbox.
        fs::create_dir(tree.path("work").join("clear")).unwrap();
        let clear = sandboxed(inside("clear"));
        assert_eq!(verdict(protected.authorize("exec", &clear, true)), ALLOWED);
    }

    /// A writable root must neither lie inside a protected tree nor cover
    /// one: covering it would hand the command the tree's contents, which is
    /// the host's limit the approval never crosses (DV-12). Containment is by
    /// directory, so a sibling that merely shares the spelling is clear.
    // @proves DV-12 DV-28
    #[test]
    fn a_writable_root_that_covers_or_enters_a_protected_tree_is_refused() {
        let tree = Tree::new();
        fs::create_dir_all(tree.path("work").join("store").join("inner")).unwrap();
        fs::create_dir(tree.path("work").join("store-more")).unwrap();
        let protected = ProtectedRoots::new([tree.path("work").join("store")]);
        let under = |writable: &str| {
            let mut params = tree.params("exec");
            params.insert("policy".into(), json!({"apply_sandbox": true, "outside_sandbox": false,
                "sandbox_paths": {"writable": [writable]}}));
            params
        };
        // `work` covers `work/store`: refused, although `work` itself is not inside it.
        assert_eq!(verdict(protected.authorize("exec", &under("."), true)), DENIED, "covering");
        // Spelled with a trailing dot it is the same directory.
        assert_eq!(verdict(protected.authorize("exec", &under("./."), true)), DENIED, "covering, with a dot");
        // Spelled as an absolute path it is still the same directory.
        assert_eq!(verdict(protected.authorize("exec", &under(tree.path("work").to_str().unwrap()), true)), DENIED, "covering, absolute");
        // Inside the tree is refused as a path in the tree.
        assert_eq!(verdict(protected.authorize("exec", &under("store/inner"), true)), DENIED, "inside");
        // A sibling that shares only the spelling prefix is clear of it.
        assert_eq!(verdict(protected.authorize("exec", &under("store-more"), true)), ALLOWED, "a prefix neighbour");
        // Not enforced, the same covering root is not refused on this account.
        assert_eq!(verdict(protected.authorize("exec", &under("."), false)), ALLOWED, "no sandbox");
    }

    /// A profile that declares nothing protects nothing: every path is
    /// admitted exactly as before, and a malformed path keeps the refusal it
    /// always had.
    // @proves DV-28
    #[test]
    fn without_declared_trees_nothing_is_protected() {
        let tree = Tree::new();
        let none = ProtectedRoots::default();
        assert!(none.is_empty());
        for operation in LAUNCH_OPERATIONS {
            let mut params = tree.params(operation);
            params.insert("cwd".into(), json!(tree.path("store")));
            assert_eq!(verdict(none.authorize(operation, &params, false)), ALLOWED, "{operation}");
        }
        let mut missing = tree.params("exec");
        missing.remove("cwd");
        assert_eq!(verdict(none.authorize("exec", &missing, false)), Err("INVALID_ARGUMENT"));
    }

    /// The unprotected listener keeps every refusal it had, item by item: a
    /// relative `cwd`, a NUL in a path, a writable root that is not a string,
    /// and a writable root the sandbox host never applies are all still
    /// refused or admitted exactly as before any tree could be declared. The
    /// sandbox gate changes nothing on a host without protection.
    // @proves DV-28
    #[test]
    fn an_unprotected_listener_keeps_the_refusals_it_always_had() {
        let tree = Tree::new();
        let none = ProtectedRoots::default();
        // A relative `cwd` was never admitted, with or without the sandbox.
        let mut relative = tree.params("exec");
        relative.insert("cwd".into(), json!("work"));
        assert_eq!(verdict(none.authorize("exec", &relative, false)), Err("INVALID_ARGUMENT"), "relative cwd");
        assert_eq!(verdict(none.authorize("exec", &relative, true)), Err("INVALID_ARGUMENT"), "relative cwd, enforced");
        // A NUL in `cwd` was never admitted.
        let mut nul = tree.params("exec");
        nul.insert("cwd".into(), json!(format!("{}/wo\0rk", tree.path("work").display())));
        assert_eq!(verdict(none.authorize("exec", &nul, false)), Err("INVALID_ARGUMENT"), "NUL in cwd");
        // A writable root that is not a string is refused whether or not the
        // host would apply the sandbox: its shape is checked everywhere.
        let sandboxed = |writable: serde_json::Value| {
            let mut params = tree.params("exec");
            params.insert("policy".into(), json!({"apply_sandbox": true, "outside_sandbox": false,
                "sandbox_paths": {"writable": [writable]}}));
            params
        };
        let malformed = sandboxed(json!(7));
        assert_eq!(verdict(none.authorize("exec", &malformed, true)), Err("INVALID_ARGUMENT"), "non-string writable, enforced");
        assert_eq!(verdict(none.authorize("exec", &malformed, false)), Err("INVALID_ARGUMENT"), "non-string writable, not enforced");
        // A well-formed writable root is admitted on both, and an escaping
        // request carries none to check.
        let well_formed = sandboxed(json!("."));
        assert_eq!(verdict(none.authorize("exec", &well_formed, true)), ALLOWED);
        assert_eq!(verdict(none.authorize("exec", &well_formed, false)), ALLOWED);
        let mut escaping = sandboxed(json!("."));
        escaping.insert("policy".into(), json!({"apply_sandbox": true, "outside_sandbox": true, "sandbox_paths": {"writable": [7]}}));
        assert_eq!(verdict(none.authorize("exec", &escaping, true)), ALLOWED, "an escaping request carries no writable roots");
    }

    /// Operations that launch nothing are outside this admission.
    // @proves DV-28
    #[test]
    fn operations_that_launch_nothing_are_not_admitted() {
        let tree = Tree::new();
        let protected = ProtectedRoots::new([tree.path("work")]);
        for operation in ["exec.log", "exec.yield", "process.status", "process.log", "process.wait",
            "process.terminate", "terminal.status", "terminal.input", "terminal.output", "terminal.close",
            "file.read", "file.write", "mcp.open"] {
            assert_eq!(verdict(protected.authorize(operation, &tree.params("exec"), false)), ALLOWED, "{operation}");
        }
    }

    /// The roots themselves: only absolute, distinct roots are kept.
    // @proves DV-28
    #[test]
    fn only_absolute_distinct_roots_are_kept() {
        let tree = Tree::new();
        let kept = ProtectedRoots::new([tree.path("store"), tree.path("store"), PathBuf::from("relative"), tree.path("work")]);
        assert_eq!(kept, ProtectedRoots::new([tree.path("store"), tree.path("work")]));
        assert!(ProtectedRoots::new([PathBuf::from("relative")]).is_empty());
    }
}
