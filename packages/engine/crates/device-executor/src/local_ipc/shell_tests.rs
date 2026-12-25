//! DV-09 / DV-13 at the Local device: the plain Shell and the sandbox
//! mechanism are two independent facts. A host without a usable mechanism
//! still accepts commands that carry no sandbox policy, and explicitly
//! refuses — before anything is spawned — a command that asked for the
//! sandbox.
//!
//! These tests state the host fact directly (`Sandbox::Unavailable`) and
//! exercise the decision in front of the launch, so they do not depend on
//! the machine's own `/usr/bin/sandbox-exec`.

use serde_json::json;

use super::*;

const UNAVAILABLE: Sandbox = Sandbox::Unavailable;

fn fixture() -> (tempfile::TempDir, PathBuf) {
    let fixture = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(fixture.path()).unwrap();
    (fixture, root)
}

fn restricted() -> serde_json::Value {
    json!({"apply_sandbox":true,"outside_sandbox":false,"sandbox_paths":{"writable":["."]}})
}

fn plain() -> serde_json::Value {
    json!({"apply_sandbox":false,"outside_sandbox":false})
}

/// A Shell whose host has the plain `/bin/sh` but no verified mechanism.
fn without_mechanism() -> Shell {
    Shell::with_sandbox(account(), UNAVAILABLE)
}

fn account() -> Account {
    let lookup = format!(
        "name: fixture\ndir: {}\nshell: /bin/sh\n",
        fs::canonicalize(std::env::temp_dir()).unwrap().display()
    );
    Account::from_lookup(lookup.as_bytes()).expect("fixture account")
}

#[test]
fn shell_environment_contains_the_platform_command_path() {
    let environment = account().environment(Path::new("/tmp"), "/bin/sh");
    let path = environment.get("PATH").unwrap();
    #[cfg(target_os = "macos")]
    assert_eq!(path, "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin");
    #[cfg(target_os = "linux")]
    assert_eq!(path, "/usr/local/bin:/usr/bin:/bin:/usr/local/sbin:/usr/sbin:/sbin");
}

/// Build the preparation input with no host denial, as every launch did
/// before host trees existed.
fn params(root: &Path, command: &str, policy: serde_json::Value) -> CommandParams<'static> {
    denied_params(root, command, policy, &[])
}

/// The same input with the host's protected trees riding beside it.
fn denied_params<'a>(
    root: &Path,
    command: &str,
    policy: serde_json::Value,
    sandbox_denials: &'a [PathBuf],
) -> CommandParams<'a> {
    CommandParams {
        root: root.to_string_lossy().into_owned(),
        cwd: root.to_string_lossy().into_owned(),
        command: Some(command.into()),
        policy: serde_json::from_value(policy).unwrap(),
        env: Environment::default(),
        sandbox_denials,
    }
}

fn refused(result: Result<(PathBuf, Option<String>, Bootstrap), Fault>) -> Fault {
    match result {
        Ok(_) => panic!("the device must refuse a sandbox it cannot apply"),
        Err(fault) => fault,
    }
}

// The reported fact is `none` with a reason, not `seatbelt` with the Shell
// hidden behind it.
#[test]
fn unavailable_mechanism_reports_none_with_a_reason() {
    let (sandbox, reason) = without_mechanism().sandbox_fact();
    assert_eq!(sandbox, "none");
    assert!(!reason.is_empty());
    assert_eq!(Sandbox::Seatbelt.fact(), ("seatbelt", ""));
    assert_ne!(sandbox_fact_reason(&without_mechanism()), "");
}

fn sandbox_fact_reason(shell: &Shell) -> &'static str {
    shell.sandbox_fact().1
}

// State 1: no sandbox policy -> the mechanism is not consulted at all; the
// command prepares a plain launch under the host's authority.
#[test]
fn without_a_policy_preparation_does_not_consult_the_mechanism() {
    let (_fixture, root) = fixture();
    let shell = without_mechanism();
    let (cwd, profile, bootstrap) = shell
        .prepare(params(&root, "printf bare", plain()), None)
        .map_err(|fault| fault.error.code)
        .expect("a command without a sandbox policy must not depend on the mechanism");
    assert_eq!(cwd, root);
    assert!(profile.is_none(), "no sandbox policy means no sandbox profile");
    assert!(matches!(bootstrap.target, Target::Command(_)));
}

// State 2: an explicit sandbox request on a host without the mechanism -> the
// device refuses with DEVICE_UNSUPPORTED, known not executed. This happens in
// `prepare`, i.e. before any launcher process exists.
#[test]
fn explicit_sandbox_request_is_refused_before_spawn_without_the_mechanism() {
    let (_fixture, root) = fixture();
    let shell = without_mechanism();
    for (label, policy) in [
        ("restricted", restricted()),
        ("escape", json!({"apply_sandbox":true,"outside_sandbox":true})),
    ] {
        let fault = refused(shell.prepare(params(&root, "printf escaped", policy.clone()), None));
        assert_eq!(fault.error.code, "DEVICE_UNSUPPORTED", "{label}");
        assert_eq!(fault.error.detail, shell.sandbox_fact().1, "{label}");
        assert!(fault.rejected, "{label}: a refusal is a rejection");
        assert!(
            matches!(fault.certainty, super::super::Certainty::NotExecuted),
            "{label}: nothing was spawned"
        );
        let _ = policy;
    }
}

// The refusal also covers a terminal that asked for the restricted policy: the
// PTY slave does not change the fact that the mechanism is missing.
#[test]
fn restricted_terminal_is_refused_before_spawn_without_the_mechanism() {
    let (_fixture, root) = fixture();
    let shell = without_mechanism();
    let fault = refused(shell.prepare(
        params(&root, "exit 0", restricted()),
        Some(Path::new("/dev/ttys-fixture")),
    ));
    assert_eq!(fault.error.code, "DEVICE_UNSUPPORTED");
    assert!(matches!(fault.certainty, super::super::Certainty::NotExecuted));
}

// A malformed policy is still an argument error, not a "mechanism missing"
// refusal: the two are different facts and must not be confused.
#[test]
fn malformed_policy_stays_an_argument_error_without_the_mechanism() {
    let (_fixture, root) = fixture();
    let shell = without_mechanism();
    let fault = refused(shell.prepare(
        params(
            &root,
            "exit 0",
            json!({"apply_sandbox":false,"outside_sandbox":true}),
        ),
        None,
    ));
    assert_eq!(fault.error.code, "INVALID_ARGUMENT");
}

// With the mechanism verified, the same restricted policy prepares normally:
// the refusal is about the host fact, not about the policy shape.
#[test]
fn restricted_policy_prepares_when_the_mechanism_is_verified() {
    let (_fixture, root) = fixture();
    let shell = Shell::with_sandbox(account(), Sandbox::Seatbelt);
    let (_cwd, profile, _bootstrap) = shell
        .prepare(params(&root, "exit 0", restricted()), None)
        .map_err(|fault| fault.error.code)
        .expect("a verified mechanism prepares the restricted policy");
    let profile = profile.expect("a restricted policy produces a sandbox profile");
    assert!(profile.contains("(deny file-write*)"));
    assert!(profile.contains("allow file-write*"));
}

// The probe's own restricted verification is the one path allowed to prepare
// a restricted policy without a verified mechanism yet.
#[test]
fn probe_verification_path_bypasses_the_mechanism_check() {
    let (_fixture, root) = fixture();
    let shell = without_mechanism();
    let (_cwd, profile, _bootstrap) = shell
        .prepare_unchecked(params(&root, "exit 0", restricted()), None)
        .map_err(|fault| fault.error.code)
        .expect("the probe must be able to prepare the restricted launch");
    assert!(profile.is_some());
}

// Linux resolves the account from the local passwd database. These tests
// drive the resolver directly; they do not read the host's `/etc/passwd`.

/// A real, canonical home directory, as the passwd entry would name it.
fn home_str() -> String {
    fs::canonicalize(std::env::temp_dir())
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned()
}

fn passwd_entry(uid: u32, home: &str, shell: &str) -> String {
    format!("svc:x:{uid}:{uid}::{home}:{shell}\n")
}

/// `login_shell` without `Result::unwrap`, which needs `Fault: Debug`.
fn login_shell_of(account: &Account) -> Result<&str, &str> {
    match account.login_shell() {
        Ok(shell) => Ok(shell),
        Err(fault) => Err(fault.error.code),
    }
}

// A single entry holding the uid resolves to home, name and login shell.
#[test]
fn passwd_resolves_a_single_matching_uid() {
    let home = home_str();
    let passwd = format!("root:x:0:0:/root:/bin/bash\n{}", passwd_entry(4242, &home, "/bin/bash"));
    let account = account_from_passwd(passwd.as_bytes(), 4242).expect("the uid has one entry");
    assert_eq!(account.into_home(), PathBuf::from(&home));
    let passwd = format!("root:x:0:0:/root:/bin/bash\n{}", passwd_entry(4242, &home, ""));
    let account = account_from_passwd(passwd.as_bytes(), 4242).expect("an empty shell falls back");
    assert_eq!(login_shell_of(&account), Ok("/bin/sh"));
}

// Two entries sharing the uid are ambiguous: no account is reported rather
// than picking one. The device then reports no Shell instead of guessing.
#[test]
fn passwd_rejects_an_ambiguous_uid() {
    let home = home_str();
    let passwd = format!(
        "{}{}",
        passwd_entry(4242, &home, "/bin/sh"),
        passwd_entry(4242, &home, "/bin/bash")
    );
    assert!(account_from_passwd(passwd.as_bytes(), 4242).is_none());
}

// A uid nobody holds, a malformed line, or a home that is not an absolute
// existing directory yields no account. Nothing is invented.
#[test]
fn passwd_yields_no_account_for_unknown_or_invalid_entries() {
    let home = home_str();
    assert!(account_from_passwd(passwd_entry(1, &home, "/bin/sh").as_bytes(), 2).is_none());
    assert!(account_from_passwd(b"not a passwd line\n", 0).is_none());
    assert!(account_from_passwd(passwd_entry(4242, "relative/home", "/bin/sh").as_bytes(), 4242).is_none());
    assert!(account_from_passwd(passwd_entry(4242, "/nonexistent-home-xyz", "/bin/sh").as_bytes(), 4242).is_none());
}

// Field data that cannot be represented in the shared lookup record is
// refused, so a crafted entry cannot inject a second record or a shell line.
// A passwd line cannot itself contain a newline, so the remaining surfaces
// are an empty name, a non-UTF-8 database and an empty one.
#[test]
fn passwd_refuses_unrepresentable_field_data() {
    let home = home_str();
    let empty_name = format!(":x:4242:4242::{home}:/bin/sh\n");
    assert!(account_from_passwd(empty_name.as_bytes(), 4242).is_none());
    assert!(account_from_passwd(&[0xff, 0xfe, b'\n'], 4242).is_none());
    assert!(account_from_passwd(b"", 4242).is_none());
    // Extra or missing columns are not passwd entries.
    assert!(account_from_passwd(b"a:b:4242:4242::/tmp:/bin/sh:extra\n", 4242).is_none());
    assert!(account_from_passwd(b"a:b:4242:4242::/tmp\n", 4242).is_none());
}

// The login shell whitelist is the host's own gate: an account whose shell
// is outside the managed set cannot open a managed terminal, on either host.
#[test]
fn passwd_account_keeps_the_login_shell_whitelist() {
    let home = home_str();
    let passwd = passwd_entry(4242, &home, "/usr/local/bin/fish");
    let account = account_from_passwd(passwd.as_bytes(), 4242).expect("the entry itself is valid");
    assert_eq!(login_shell_of(&account), Err("DEVICE_UNSUPPORTED"));
}

// Host sandbox denials (the Seatbelt layer, `sandbox::profile`): the trees the
// host itself protects travel beside the request as `sandbox_denials`, never
// inside the protocol params, and reach the real sandbox only when the request
// itself asks for the restricted sandbox. These tests pin the profile text so
// they do not depend on the machine's own `/usr/bin/sandbox-exec`; the last
// one runs the real mechanism when the host has one.

/// A verified host: the refusal under test is never the missing mechanism.
fn verified() -> Shell {
    Shell::with_sandbox(account(), Sandbox::Seatbelt)
}

fn profile_of(shell: &Shell, params: CommandParams<'_>) -> Result<Option<String>, Fault> {
    shell.prepare(params, None).map(|(_, profile, _)| profile)
}

/// The profile a preparation must have produced. `Fault` has no `Debug`, so
/// the code is what an unexpected refusal reports, as the tests above do.
fn expect_profile(result: Result<Option<String>, Fault>) -> String {
    result
        .map_err(|fault| fault.error.code)
        .expect("the verified host prepares the restricted launch")
        .expect("a restricted policy produces a sandbox profile")
}

/// The one rule a host tree becomes, in the canonical spelling Seatbelt sees.
fn denial_rule(path: &Path) -> String {
    format!(
        "(deny file-read* file-write* (subpath {}))\n",
        serde_json::to_string(path.to_str().unwrap()).unwrap()
    )
}

/// What a refusal reports: the code, the detail, and whether the caller may
/// rely on nothing having run. `Certainty::NotExecuted` is that fact; the
/// `rejected` flag is only which wire branch carries it, and differs between
/// a policy refusal (`files::invalid`) and a filesystem refusal mapped by
/// `files::file_error`, which is `Failed` yet equally not executed.
fn code_of<T>(result: Result<T, Fault>) -> (&'static str, &'static str, bool) {
    match result {
        Ok(_) => panic!("the device must refuse this launch"),
        Err(fault) => {
            assert!(
                matches!(fault.certainty, super::super::Certainty::NotExecuted),
                "a refusal in preparation means nothing was dispatched"
            );
            let (code, detail) = fault.code_and_detail();
            (code, detail, fault.rejected)
        }
    }
}

// Anchor: with no host tree the restricted profile is exactly what it was.
// The ordinary local IPC passes none, so its launches must not change.
#[test]
fn without_host_trees_the_restricted_profile_is_unchanged() {
    let (fixture, root) = fixture();
    let plain = verified()
        .prepare(params(&root, "exit 0", restricted()), None)
        .map(|(_, profile, _)| profile);
    let plain = expect_profile(plain);
    let also = expect_profile(profile_of(
        &verified(),
        denied_params(&root, "exit 0", restricted(), &[]),
    ));
    assert_eq!(plain, also);
    assert!(!plain.contains("deny file-read*"), "no host tree, no read denial");
    drop(fixture);
}

// Each host tree is appended as one read-and-write denial, after the caller's
// own writable grants. Seatbelt lets the last matching rule decide, so the
// host's denial wins over an earlier `allow` and the caller has no rule kind
// that is emitted later and could relax it.
#[test]
fn host_trees_are_appended_as_read_and_write_denials_after_the_callers_grants() {
    let (fixture, root) = fixture();
    let secret = root.join("secret");
    fs::create_dir(&secret).unwrap();
    let other = root.join("other");
    fs::create_dir(&other).unwrap();
    let secret = fs::canonicalize(&secret).unwrap();
    let other = fs::canonicalize(&other).unwrap();
    let profile = expect_profile(profile_of(
        &verified(),
        denied_params(&root, "exit 0", restricted(), &[secret.clone(), other.clone()]),
    ));
    let writable = profile
        .match_indices("allow file-write* (subpath")
        .last()
        .map(|(at, _)| at)
        .expect("the caller's writable grant is in the profile");
    let first = profile
        .find(&denial_rule(&secret))
        .unwrap_or_else(|| panic!("the first host tree is denied: {profile}"));
    let second = profile.find(&denial_rule(&other)).expect("the second host tree is denied");
    assert!(
        writable < first && first < second,
        "host denials follow the caller's grants, in the order declared"
    );
    assert_eq!(
        profile.matches("deny file-read* file-write*").count(),
        2,
        "exactly one read-and-write denial per host tree"
    );
    assert!(profile.ends_with(&denial_rule(&other)), "the last rule is a host denial");
    drop(fixture);
}

// The caller may grant writing to a directory that contains a host tree; the
// host tree still denies both reading and writing inside it. This is the case
// the ordering above exists for.
#[test]
fn a_host_tree_inside_the_callers_writable_grant_is_still_denied() {
    let (fixture, root) = fixture();
    let secret = root.join("secret");
    fs::create_dir(&secret).unwrap();
    let secret = fs::canonicalize(&secret).unwrap();
    let profile = expect_profile(profile_of(
        &verified(),
        denied_params(&root, "exit 0", restricted(), std::slice::from_ref(&secret)),
    ));
    let grant = profile
        .find(&format!(
            "(allow file-write* (subpath {}))\n",
            serde_json::to_string(root.to_str().unwrap()).unwrap()
        ))
        .expect("the caller's grant covers the root, hence the host tree");
    let denial = profile.find(&denial_rule(&secret)).unwrap();
    assert!(grant < denial, "the host denial is the later, deciding rule");
    drop(fixture);
}

// The caller's path bound is the caller's own: host trees are not counted
// against it, and a caller at the bound is still admitted with host trees.
#[test]
fn host_trees_are_not_counted_against_the_callers_path_bound() {
    let (fixture, root) = fixture();
    let full = json!({"apply_sandbox":true,"outside_sandbox":false,
        "sandbox_paths":{"write_denied": vec!["x"; 128]}});
    let over = json!({"apply_sandbox":true,"outside_sandbox":false,
        "sandbox_paths":{"write_denied": vec!["x"; 129]}});
    let trees: Vec<PathBuf> = vec![root.clone(); 200];
    let (code, _, _) = code_of(profile_of(&verified(), denied_params(&root, "exit 0", over, &[])));
    assert_eq!(code, "RESOURCE_EXHAUSTED", "129 caller paths are still too many");
    let profile = profile_of(&verified(), denied_params(&root, "exit 0", full, &trees))
        .map_err(|fault| fault.error.code)
        .expect("128 caller paths plus 200 host trees fit");
    let profile = profile.unwrap();
    assert_eq!(profile.matches("deny file-read* file-write*").count(), 200);
    assert!(profile.len() <= 64 * 1024);
    drop(fixture);
}

// The one bound the host trees do share with the caller's paths is the
// profile's byte ceiling. A profile too large for it is refused, not clipped.
#[test]
fn host_trees_are_bounded_by_the_profile_byte_ceiling() {
    let (fixture, root) = fixture();
    let long = "d".repeat(200);
    let trees: Vec<PathBuf> = (0..600).map(|_| root.join(&long)).collect();
    let (code, detail, rejected) = code_of(profile_of(
        &verified(),
        denied_params(&root, "exit 0", restricted(), &trees),
    ));
    assert_eq!(code, "RESOURCE_EXHAUSTED");
    assert_eq!(detail, "Local sandbox profile is too large");
    assert!(rejected, "a refusal is a rejection");
    drop(fixture);
}

// A host tree is a restriction, so it is meaningless without the sandbox. A
// request that carries one without asking for the restricted sandbox is
// refused before anything is spawned rather than run unprotected.
#[test]
fn host_trees_are_refused_without_the_restricted_sandbox() {
    let (fixture, root) = fixture();
    let tree = [root.clone()];
    for (label, policy) in [
        ("plain", plain()),
        ("escape", json!({"apply_sandbox":true,"outside_sandbox":true})),
    ] {
        let (code, _, rejected) = code_of(profile_of(
            &verified(),
            denied_params(&root, "exit 0", policy, &tree),
        ));
        assert_eq!(code, "INVALID_ARGUMENT", "{label}");
        assert!(rejected, "{label}: nothing was spawned");
    }
    // Without a host tree both policies still prepare as they always did.
    let escape = json!({"apply_sandbox":true,"outside_sandbox":true});
    let prepared = |policy| {
        profile_of(&verified(), denied_params(&root, "exit 0", policy, &[]))
            .map_err(|fault| fault.error.code)
            .expect("a launch without host trees prepares as before")
    };
    assert!(prepared(plain()).is_none());
    assert!(prepared(escape).is_some());
    drop(fixture);
}

// A host tree that cannot be resolved fails the launch before dispatch, and
// the fault names no path: the tree is the host's business, not the caller's.
// What cannot be resolved is a tree that is not absolute, one with a file for
// an ancestor, or one no profile can spell. A tree that does not exist yet is
// not one of them: `resolve_target` keeps a missing suffix, so the tree is
// protected before anything creates it, exactly as the caller's own denied
// paths are.
#[test]
fn an_unresolvable_host_tree_fails_before_dispatch_without_echoing_it() {
    let (fixture, root) = fixture();
    let file = root.join("a-file");
    fs::write(&file, b"not a directory").unwrap();
    let (code, detail, rejected) = code_of(profile_of(
        &verified(),
        denied_params(&root, "exit 0", restricted(), &[PathBuf::from("relative-tree")]),
    ));
    assert_eq!(code, "INVALID_ARGUMENT");
    assert!(!detail.contains("relative-tree"), "the fault must not name the tree: {detail}");
    // A relative tree is refused by the filesystem resolver, so it travels the
    // `Failed` branch exactly like the not-a-directory case below. Both carry
    // `NotExecuted` (asserted in `code_of`), which is the fact that matters.
    assert!(!rejected, "a resolver refusal is a failure, as for the caller's own paths");
    let beneath_file = file.join("tree");
    let (code, detail, rejected) = code_of(profile_of(
        &verified(),
        denied_params(&root, "exit 0", restricted(), &[beneath_file]),
    ));
    assert_eq!(code, "NOT_A_DIRECTORY");
    assert!(
        !detail.contains(&file.to_str().unwrap()),
        "the fault must not name the tree: {detail}"
    );
    assert!(!rejected, "a filesystem refusal is a failure, as for the caller's own paths");
    let unspellable = PathBuf::from(format!("{}/\u{1}", root.display()));
    let (code, detail, rejected) = code_of(profile_of(
        &verified(),
        denied_params(&root, "exit 0", restricted(), &[unspellable]),
    ));
    assert_eq!(code, "INVALID_ARGUMENT");
    assert_eq!(detail, "A sandbox path is not representable");
    assert!(rejected);
    // A tree that does not exist yet is protected, not refused: its existing
    // ancestors are resolved and the missing suffix is kept.
    let missing = root.join("not-yet-created");
    let profile = profile_of(
        &verified(),
        denied_params(&root, "exit 0", restricted(), std::slice::from_ref(&missing)),
    )
    .map_err(|fault| fault.error.code)
    .expect("a tree that does not exist yet is a valid denial")
    .unwrap();
    let resolved_root = fs::canonicalize(&root).unwrap();
    assert!(profile.contains(&denial_rule(&resolved_root.join("not-yet-created"))));
    drop(fixture);
}

// The permission rule is unchanged: a host tree does not make the missing
// mechanism usable. On a host without it, a restricted request with host
// trees is refused before any spawn exactly like one without.
#[test]
fn host_trees_do_not_bypass_the_missing_mechanism_refusal() {
    let (fixture, root) = fixture();
    let fault = refused(without_mechanism().prepare(
        denied_params(&root, "exit 0", restricted(), std::slice::from_ref(&root)),
        None,
    ));
    assert_eq!(fault.error.code, "DEVICE_UNSUPPORTED");
    assert!(fault.rejected);
    assert!(matches!(fault.certainty, super::super::Certainty::NotExecuted));
    drop(fixture);
}

// The real mechanism, when this host has one: a host tree is unreadable and
// unwritable from inside the sandbox, including a tree the caller was granted
// for writing, while the rest of the grant stays writable. Skipped, not
// failed, where `/usr/bin/sandbox-exec` is not verified.
#[cfg(target_os = "macos")]
#[test]
fn real_seatbelt_denies_reading_and_writing_a_host_tree() {
    let Some(shell) = Shell::probe(&|| false) else {
        return;
    };
    if shell.sandbox_fact().0 != "seatbelt" {
        eprintln!("skipping: no verified Seatbelt on this host");
        return;
    }
    let (fixture, root) = fixture();
    let secret = root.join("secret");
    fs::create_dir(&secret).unwrap();
    fs::write(secret.join("inside.txt"), b"host-secret\n").unwrap();
    let secret = fs::canonicalize(&secret).unwrap();
    let command = concat!(
        "if cat secret/inside.txt >/dev/null 2>&1; then echo READ_OK; else echo READ_DENIED; fi; ",
        "if : > secret/new.txt 2>/dev/null; then echo WRITE_OK; else echo WRITE_DENIED; fi; ",
        "if : > outside.txt 2>/dev/null; then echo GRANT_OK; else echo GRANT_DENIED; fi"
    );
    let (cwd, profile, bootstrap) = shell
        .prepare(
            denied_params(&root, command, restricted(), std::slice::from_ref(&secret)),
            None,
        )
        .map_err(|fault| fault.error.code)
        .expect("the verified host prepares the restricted launch");
    let profile = profile.expect("a restricted policy produces a sandbox profile");
    let launch::Started {
        mut job,
        mut output,
        ..
    } = launch::start(&cwd, Some(&profile), None, &bootstrap, &|| false)
        .map_err(|fault| fault.error.code)
        .expect("the real mechanism starts the restricted launch");
    let capture = capture(
        &mut job,
        &mut output,
        4096,
        Instant::now() + PROBE_TIME,
        &|| false,
        None,
    )
    .unwrap();
    assert!(!capture.timed_out, "the probe command finished within its budget");
    let text = String::from_utf8_lossy(&capture.bytes);
    assert!(text.contains("READ_DENIED"), "the host tree is unreadable: {text}");
    assert!(text.contains("WRITE_DENIED"), "the host tree is unwritable: {text}");
    assert!(text.contains("GRANT_OK"), "the caller's grant outside the tree still writes: {text}");
    assert!(!secret.join("new.txt").exists(), "nothing was written into the host tree");
    assert!(root.join("outside.txt").exists(), "the caller's grant was honoured");
    drop(fixture);
}

// ---------------------------------------------------------------------------
// DV-09 explicit probe: `capabilities.params.probe_sandbox: true`
//
// These run on every host, macOS included. They pin the two decisions that
// do not depend on which mechanism a host has: the explicit request is the
// one thing that may re-measure, and whatever it measures still only decides
// whether a *sandboxed* request may run — never whether a request runs at all.
// The Linux re-measurement itself (`linux_probe::revalidate`) needs a real
// Bubblewrap and is type-checked here, measured on a Linux host.
// ---------------------------------------------------------------------------

// The explicit probe on a host whose start-up measurement found no mechanism
// reports `none` with a reason, exactly as the start-up fact did. An explicit
// request is a request to verify, never a request to assume.
#[test]
fn explicit_probe_keeps_a_missing_mechanism_missing() {
    let shell = without_mechanism();
    let before = shell.sandbox_fact();
    assert_eq!(before.0, "none");
    let after = shell.probe_sandbox(&|| false);
    assert_eq!(after, before, "an explicit probe cannot invent a mechanism");
    assert!(!after.1.is_empty(), "`none` always carries its reason");
    assert_eq!(
        shell.sandbox_fact(),
        before,
        "the Shell keeps the measured fact"
    );
}

// After the explicit probe, a request that carries no sandbox policy still
// prepares: the sandbox fact never decides whether an ordinary command runs.
#[test]
fn after_the_explicit_probe_an_unsandboxed_command_still_prepares() {
    let (_fixture, root) = fixture();
    let shell = without_mechanism();
    let _ = shell.probe_sandbox(&|| false);
    let (_cwd, profile, _bootstrap) = shell
        .prepare(params(&root, "printf bare", plain()), None)
        .map_err(|fault| fault.error.code)
        .expect("a command without a sandbox policy never depends on the mechanism");
    assert!(profile.is_none());
}

// After the explicit probe, a request that asks for the sandbox is still
// refused before anything is spawned, with the same refusal as before the
// probe. The probe changes the fact; it does not relax the decision.
#[test]
fn after_the_explicit_probe_a_restricted_command_is_still_refused_before_spawn() {
    let (_fixture, root) = fixture();
    let shell = without_mechanism();
    let _ = shell.probe_sandbox(&|| false);
    let fault = refused(shell.prepare(params(&root, "printf sandboxed", restricted()), None));
    assert_eq!(fault.error.code, "DEVICE_UNSUPPORTED");
    assert!(fault.rejected, "a refusal is a rejection");
    assert!(
        matches!(fault.certainty, super::super::Certainty::NotExecuted),
        "nothing was spawned"
    );
}

// The Shell holds the mechanism behind one state. Reading it twice yields the
// same fact, and the comparison a launch relies on is value equality, so a
// replaced identity is never mistaken for the verified one.
#[test]
fn the_shell_state_yields_the_fact_it_was_given_and_compares_by_value() {
    let shell = without_mechanism();
    assert_eq!(shell.sandbox.get(), UNAVAILABLE);
    assert_ne!(shell.sandbox.get(), Sandbox::Seatbelt);
    let verified = Shell::with_sandbox(account(), Sandbox::Seatbelt);
    assert_eq!(verified.sandbox.get(), Sandbox::Seatbelt);
    assert_eq!(verified.sandbox_fact(), ("seatbelt", ""));
}

// ---------------------------------------------------------------------------
// DV-09 explicit probe, Linux half: the probe gate.
//
// Linux only, honestly: the gate exists on no other host, so these cannot
// even be compiled elsewhere. They are type-checked on the macOS build host
// and **run only on a Linux host**.
// ---------------------------------------------------------------------------

// A Shell whose earlier measurement failed reports that failure, not the
// "not verified" of a Shell nobody looked at. `BubblewrapUnavailable` is the
// only state that reaches the gate now (the unmeasured `Shell::deferred`
// entry was removed as an unreachable pre-position), so this is the fact a
// probe re-measures.
#[cfg(target_os = "linux")]
#[test]
fn a_failed_measurement_is_none_with_the_linux_reason() {
    let (sandbox, reason) = Sandbox::BubblewrapUnavailable(launch::sandbox_linux::REASON_OTHER).fact();
    assert_eq!(sandbox, "none");
    assert_eq!(reason, launch::sandbox_linux::REASON_OTHER);
}

// The gate admits one probe at a time. A second caller that finds it taken is
// told so, and after the first leaves, the gate can be taken again.
#[cfg(target_os = "linux")]
#[test]
fn the_probe_gate_admits_one_probe_at_a_time_and_reopens() {
    let shell = Shell::with_sandbox(account(), Sandbox::BubblewrapUnavailable(launch::sandbox_linux::REASON_OTHER));
    assert!(shell.sandbox.enter_probe(), "the first probe takes the gate");
    assert!(
        !shell.sandbox.enter_probe(),
        "a second probe must not run beside the first"
    );
    shell.sandbox.leave_probe();
    assert!(
        shell.sandbox.enter_probe(),
        "the gate reopens once the probe leaves"
    );
    shell.sandbox.leave_probe();
}

// While a probe is in flight, a plain read is not delayed by it: it returns
// the fact as it stands, at once. This is the property that keeps a general
// `capabilities` read, a Ready frame or a launch decision from queueing
// behind a slow measurement.
#[cfg(target_os = "linux")]
#[test]
fn a_plain_read_during_a_probe_returns_the_standing_fact_at_once() {
    let shell = Shell::with_sandbox(account(), Sandbox::BubblewrapUnavailable(launch::sandbox_linux::REASON_OTHER));
    assert!(
        shell.sandbox.enter_probe(),
        "take the gate: a probe is now in flight"
    );
    // No `leave_probe` here: the read must not depend on the probe finishing.
    let (sandbox, reason) = shell.sandbox_fact();
    assert_eq!(
        sandbox, "none",
        "the standing fact is the earlier failure: the probe has not reported yet"
    );
    assert_eq!(reason, launch::sandbox_linux::REASON_OTHER);
    assert!(matches!(shell.sandbox.get(), Sandbox::BubblewrapUnavailable(_)));
    shell.sandbox.leave_probe();
}
