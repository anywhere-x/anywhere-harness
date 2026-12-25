//! The public listener's Run profile file: who may turn Run on, what the
//! profile must contain, and how the file itself must be read.
//!
//! These need no Run session and run in-process. A Run session can only
//! exist inside the real `anywhere-device` binary (its launcher re-executes
//! the Device's own image), so everything that exercises one lives in the
//! integration test `tests/http_run.rs`, where Cargo binds the binary.

use std::{
    fs,
    os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::Command,
};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::*;

const DEVICE: &str = "run-profile-fixture";
const TOKEN: &str = "synthetic-run-profile-credential";
const RUN_DIAGNOSTIC: &str =
    "Device HTTP Run profile must be an owner-private file naming a valid Run scope";

/// One throwaway root: a credential digest and a work directory under a
/// private temporary directory that goes away with the fixture.
struct Fixture {
    temp: tempfile::TempDir,
    credential: PathBuf,
    work: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::Builder::new().prefix("device-run-profile-").tempdir().unwrap();
        let work = temp.path().join("work");
        fs::create_dir(&work).unwrap();
        let credential = temp.path().join("digest");
        let digest = format!("{:x}\n", Sha256::digest(TOKEN));
        private_file(&credential, digest.as_bytes());
        Self { temp, credential, work }
    }

    /// The real path of the private root, as the Device would resolve it.
    fn root(&self) -> PathBuf {
        fs::canonicalize(self.temp.path()).unwrap()
    }

    /// A profile that keeps unsandboxed launches out of scope and names the
    /// managed STDIO MCP launch directory, so the Device can honestly promise
    /// a Run (DV-02): a Run device serves Shell, processes *and* STDIO MCP.
    fn valid(&self) -> Value {
        json!({"stdio_cwd": self.work})
    }
}

fn private_file(path: &Path, bytes: &[u8]) {
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

/// The diagnostic of a refused profile. `RunProfile` deliberately has no
/// `Debug`: it holds the launch directory, and a refused load must never be
/// tempted to print what it was holding.
fn refused(path: &Path) -> String {
    match RunProfile::load(path) {
        Err(error) => error.to_string(),
        Ok(_) => panic!("the profile at {:?} must be refused", path.file_name()),
    }
}

/// A distinct file name per case; none is ever rewritten.
fn uuid() -> String {
    let mut nonce = [0; 8];
    getrandom::fill(&mut nonce).unwrap();
    format!("{:016x}", u64::from_be_bytes(nonce))
}

// @proves DV-28 DV-44
#[test]
fn a_run_profile_must_be_an_owner_private_ordinary_file() {
    let fixture = Fixture::new();
    let profile = fixture.valid();
    let good = fixture.root().join("good.profile");
    private_file(&good, &serde_json::to_vec(&profile).unwrap());
    assert!(RunProfile::load(&good).is_ok(), "the one accepted shape loads");
    let sentinel = fixture.root().to_str().unwrap().to_owned();

    let target = fixture.root().join("target.profile");
    private_file(&target, &serde_json::to_vec(&profile).unwrap());
    let alias = fixture.root().join("alias.profile");
    symlink(&target, &alias).unwrap();
    let hard = fixture.root().join("hard.profile");
    fs::hard_link(&target, &hard).unwrap();
    let directory = fixture.root().join("directory.profile");
    fs::create_dir(&directory).unwrap();
    let fifo = fixture.root().join("fifo.profile");
    assert!(Command::new("mkfifo").arg(&fifo).status().unwrap().success());

    for (case, path) in [
        ("a symlink", alias), ("a hard link", hard.clone()), ("a directory", directory),
        ("a named pipe", fifo), ("a missing file", fixture.root().join("absent.profile")),
    ] {
        let diagnostic = refused(&path);
        assert_eq!(diagnostic, RUN_DIAGNOSTIC, "{case}");
        assert_nothing_leaked(&diagnostic, case, &sentinel);
    }

    // Permissions are checked on the descriptor that is read. Each of these
    // lets the group or another account at the file, or denies the read.
    for mode in [0o640u32, 0o644, 0o610, 0o601, 0o704, 0o200] {
        fs::set_permissions(&target, fs::Permissions::from_mode(mode)).unwrap();
        let diagnostic = refused(&target);
        assert_eq!(diagnostic, RUN_DIAGNOSTIC, "mode {mode:o}");
        assert_nothing_leaked(&diagnostic, "a lax mode", &sentinel);
    }
    fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).unwrap();
    // Two names are still refused; one name again loads.
    assert_eq!(refused(&target), RUN_DIAGNOSTIC, "a second name is a way to swap the profile");
    fs::remove_file(&hard).unwrap();
    assert!(RunProfile::load(&target).is_ok(), "one name again, it loads");
}

// @proves DV-02 DV-23 DV-28 DV-46
#[test]
fn a_run_profile_with_an_unusable_shape_refuses_the_start_without_echoing_it() {
    let fixture = Fixture::new();
    let cwd = fixture.work.to_str().unwrap();
    // Every case is a complete private file whose *content* cannot be a Run
    // scope. The listener refuses to start on each, before any socket.
    let cases: Vec<(&str, Value)> = vec![
        ("a relative launch directory", json!({"stdio_cwd": "relative/dir"})),
        ("a launch directory that does not exist", json!({"stdio_cwd": format!("{cwd}/absent")})),
        ("a launch directory that is a file", json!({"stdio_cwd": fixture.credential.to_str().unwrap()})),
        ("the terminal switch of the wrong type", json!({"stdio_cwd": cwd, "allow_pty": "true"})),
        ("the scope switch of the wrong type", json!({"stdio_cwd": cwd, "allow_unsandboxed": "true"})),
        ("a truncated object", json!({"allow_unsandboxed": true})),
        // A launch approval is no longer part of the profile (DV-48): the
        // Device judges no launch approval, so naming it is an unknown field.
        ("an obsolete grant list", json!({"stdio_cwd": cwd, "stdio_grants": ["0".repeat(64)]})),
    ];
    for (case, value) in &cases {
        let file = fixture.root().join(format!("{}.profile", uuid()));
        private_file(&file, &serde_json::to_vec(value).unwrap());
        let diagnostic = refused(&file);
        assert_eq!(diagnostic, RUN_DIAGNOSTIC, "{case}");
        assert_nothing_leaked(&diagnostic, case, fixture.root().to_str().unwrap());
    }
    for (case, bytes) in [
        ("not JSON", b"{not json".to_vec()),
        ("JSON of another shape", b"[1,2,3]".to_vec()),
        ("empty", Vec::new()),
        ("oversized", vec![b' '; MAX_RUN_PROFILE_BYTES as usize + 1]),
    ] {
        let file = fixture.root().join(format!("{}.profile", uuid()));
        private_file(&file, &bytes);
        let diagnostic = refused(&file);
        assert_eq!(diagnostic, RUN_DIAGNOSTIC, "{case}");
        assert_nothing_leaked(&diagnostic, case, fixture.root().to_str().unwrap());
    }
    // The explicit profile restricts bare launches, not HTTP MCP.
    let minimal = fixture.root().join("minimal.profile");
    private_file(&minimal, &serde_json::to_vec(&json!({"stdio_cwd": cwd})).unwrap());
    let loaded = RunProfile::load(&minimal).unwrap();
    assert!(!loaded.allow_unsandboxed && loaded.allow_http_mcp);
    // The launch directory is read as its real path: the managed launch
    // checks it by identity later, so an alias here would never match.
    assert_eq!(loaded.stdio_cwd, fs::canonicalize(&fixture.work).unwrap());

    let http_only = fixture.root().join("http-only.profile");
    private_file(&http_only, &serde_json::to_vec(&json!({"allow_http_mcp": true, "stdio_cwd": cwd})).unwrap());
    let loaded = RunProfile::load(&http_only).unwrap();
    assert!(loaded.allow_http_mcp && !loaded.allow_unsandboxed);

    // The retired startup discovery field is outside the profile contract.
    let obsolete = json!({"stdio_cwd": cwd, "discover_storage_registry": true});
    assert!(matches!(
        RunProfile::from_bytes(&serde_json::to_vec(&obsolete).unwrap()),
        Err(StartupError::RunProfile)
    ));

    // Terminals are off unless the host asks: absent reads as false, an
    // explicit `true` is honoured, and anything but a bool is an unusable
    // profile (the same fixed diagnostic, nothing echoed).
    assert!(!loaded.allow_pty, "allow_pty is off when absent");
    let with_pty = fixture.root().join("pty.profile");
    private_file(&with_pty, &serde_json::to_vec(&json!({"stdio_cwd": cwd, "allow_pty": true})).unwrap());
    assert!(RunProfile::load(&with_pty).unwrap().allow_pty, "allow_pty: true is honoured");
    let bad_pty = fixture.root().join("bad-pty.profile");
    private_file(&bad_pty, &serde_json::to_vec(&json!({"stdio_cwd": cwd, "allow_pty": "yes"})).unwrap());
    assert!(RunProfile::load(&bad_pty).is_err(), "allow_pty must be a bool");
    // The HTTP MCP domain is derived from the scope switches and the launch
    // directory, so a different scope is a different domain.
    let operations = Binding::Http.operations();
    let domain = |allow_http_mcp: bool, directory: PathBuf| RunProfile {
        allow_unsandboxed: false, allow_http_mcp, stdio_cwd: directory,
        allow_pty: false, deny_roots: Vec::new(), protected: Default::default(),
        storage_registry: None,
    }.authorization_scope(&operations);
    let narrow = domain(true, fixture.work.clone());
    assert_ne!(narrow, domain(false, fixture.work.clone()), "the HTTP switch is part of the scope");
    assert_ne!(narrow, domain(true, fixture.root()), "the launch directory is part of the scope");
}

fn assert_nothing_leaked(diagnostic: &str, case: &str, sentinel: &str) {
    for hidden in [sentinel, ".profile", "stdio_cwd", "/Users/", "/home/", "/tmp/", "/private/var/"] {
        assert!(!diagnostic.contains(hidden), "{case} leaked {hidden:?}: {diagnostic}");
    }
}

#[test]
fn the_run_profile_argument_is_optional_single_and_named_on_the_usage_line() {
    assert!(USAGE.contains("--run-profile-file"));
    let base = ["--listen".into(), "127.0.0.1:0".into(), "--device-id".into(), DEVICE.into(),
        "--credential-sha256-file".into(), "unused-by-parse".into()];
    let mut without = base.to_vec();
    assert!(Config::parse(without.clone().into_iter()).unwrap().run_profile.is_none());
    without.extend(["--run-profile-file".into(), "a".into()]);
    assert_eq!(Config::parse(without.clone().into_iter()).unwrap().run_profile, Some(PathBuf::from("a")));
    // A repeated flag is a malformed command line, on any address.
    let mut repeated = without;
    repeated.extend(["--run-profile-file".into(), "b".into()]);
    assert_eq!(Config::parse(repeated.into_iter()).unwrap_err().to_string(), USAGE);
    // Without its value it is malformed too.
    let mut dangling = base.to_vec();
    dangling.extend(["--run-profile-file".into()]);
    assert_eq!(Config::parse(dangling.into_iter()).unwrap_err().to_string(), USAGE);
}

// The domain an HTTP MCP instance is bound to is a digest of the whole host
// configuration, the reverse-WS host's own algorithm. It is minted only when
// the profile turns HTTP MCP on, and differs once any scope input differs.
// @proves DV-28 DV-24
#[test]
fn the_http_mcp_domain_is_minted_only_when_switched_on_and_binds_the_whole_scope() {
    let fixture = Fixture::new();
    let operations = Binding::Http.operations();
    let profile = |allow_unsandboxed: bool, allow_http_mcp: bool, cwd: PathBuf, allow_pty: bool| RunProfile {
        allow_unsandboxed, allow_http_mcp, stdio_cwd: cwd, allow_pty,
        deny_roots: Vec::new(), protected: Default::default(),
        storage_registry: None,
    };
    let reference = profile(true, true, fixture.work.clone(), false);
    let domain = reference.authorization_scope(&operations);
    assert_eq!(domain.len(), 64);
    assert!(domain.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()));
    // The digest is stable for the same configuration, as an instance's
    // binding must be across requests.
    assert_eq!(profile(true, true, fixture.work.clone(), false).authorization_scope(&operations), domain);
    // Every scope input changes the domain. Terminals are one of them, bound
    // as the reverse-WS host binds its own `enable_pty`.
    for changed in [
        profile(false, true, fixture.work.clone(), false),
        profile(true, false, fixture.work.clone(), false),
        profile(true, true, fixture.root(), false),
        profile(true, true, fixture.work.clone(), true),
    ] {
        assert_ne!(changed.authorization_scope(&operations), domain);
    }
    // The operation set is part of the domain.
    let narrowed: HashSet<String> = operations.iter().filter(|op| *op != "terminal.open").cloned().collect();
    assert_ne!(reference.authorization_scope(&narrowed), domain);
    // The public scope is the whole contract: nothing is widened beyond it,
    // and the profile never adds an operation the contract does not know.
    assert!(operations.contains("capabilities") && operations.contains("exec") && operations.contains("mcp.open"));
    let schema = Schema::load().unwrap();
    assert_eq!(operations.len(), schema.operations.len() + schema.file_mutation_grants.len());
}
